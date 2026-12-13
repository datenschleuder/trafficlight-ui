package store

import (
	"net/url"
	"strconv"
	"strings"

	"traefikgui/internal/model"
)

// Filter beschreibt die Auswahl von Access-Log-Einträgen. Leere Felder filtern nicht.
type Filter struct {
	Text    string // Volltext (klein geschrieben) über Pfad, UA, IP, Host, Land, Status, dynamische Felder
	Site    string // exakt (normalisierter Host)
	Host    string // Teilstring des normalisierten Hosts (klein geschrieben)
	Domain  string // Domain samt Subdomains (klein geschrieben): "a.de" passt auf a.de und x.a.de, nicht auf xa.de
	Router  string
	Service string
	Method  string
	Pod     string
	Country string
	Client  string
	Route   string
	UA      string
	Status  int   // exakter Statuscode, 0 = egal
	Classes uint8 // Bitmaske erlaubter Statusklassen (Bit n = nxx); 0 = alle
	MinDur  float64
	NoInt   bool // interne Router (…@internal) ausblenden
	NoBots  bool
	NoDC    bool       // Clients aus Rechenzentrums-Netzen ausblenden
	X       []model.KV // dynamische Felder: Feld = Wert
	// Human: Client-Kennzahl und -Liste zählen nur Clients, die sich im Zeitraum wie ein
	// Browser bzw. eine App verhalten haben (siehe evidence). Filtert keine Requests.
	Human     bool
	HumanUA   []string // User-Agent-Präfixe (ohne Groß-/Kleinschreibung), die als Nachweis gelten
	HumanPath []string // Pfad-Präfixe (z. B. "/api/"); Abruf gilt nur mit Referer derselben Site als Nachweis
	// HumanHeader: Request-Header (K, ohne "request_"), deren Wert V als Teilstring (ohne
	// Groß-/Kleinschreibung) enthält, gelten als Nachweis; leeres V = jeder nicht leere Wert.
	// Traefik muss den Header loggen (--accesslog.fields.headers.names.<K>=keep).
	HumanHeader []model.KV
}

// refererField ist das dynamische Feld, in dem Traefik den Referer-Header ablegt
// (--accesslog.fields.headers.names.Referer=keep).
const refererField = "request_Referer"

// assetExts sind Endungen von Unterressourcen, die nur ein Browser beim Darstellen einer
// Seite nachlädt. Bewusst ohne .ico/.txt/.xml/.html: die rufen auch Crawler direkt ab.
var assetExts = map[string]bool{
	".js": true, ".mjs": true, ".css": true, ".woff": true, ".woff2": true, ".ttf": true, ".otf": true,
	".png": true, ".jpg": true, ".jpeg": true, ".gif": true, ".webp": true, ".avif": true, ".svg": true,
	".webmanifest": true,
}

// isAsset meldet, ob ein Pfad (ohne Query) auf eine Unterressource zeigt.
func isAsset(route string) bool {
	if !strings.HasPrefix(route, "/") {
		return false
	}
	name := route[strings.LastIndexByte(route, '/')+1:]
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		return assetExts[strings.ToLower(name[i:])]
	}
	return false
}

func (f *Filter) inHumanPath(route string) bool {
	for _, p := range f.HumanPath {
		if p != "" && strings.HasPrefix(route, p) {
			return true
		}
	}
	return false
}

// refererSite liefert die normalisierte Site eines Referer-Werts ("" wenn ungültig).
func refererSite(ref string) string {
	u, err := url.Parse(ref)
	if err != nil || u.Host == "" {
		return ""
	}
	return model.SiteOf(u.Host)
}

func (f *Filter) humanUA(ua string) bool {
	for _, p := range f.HumanUA {
		if p != "" && len(ua) >= len(p) && strings.EqualFold(ua[:len(p)], p) {
			return true
		}
	}
	return false
}

// InDomain meldet, ob site die Domain selbst oder eine ihrer Subdomains ist.
func InDomain(site, domain string) bool {
	if len(site) == len(domain) {
		return site == domain
	}
	return len(site) > len(domain) && site[len(site)-len(domain)-1] == '.' && strings.HasSuffix(site, domain)
}

const allClasses = 0x3f

func statusClass(st int) uint8 {
	c := st / 100
	if c < 0 || c > 5 {
		c = 0
	}
	return uint8(c)
}

// NeedsDetail meldet, ob der Filter Felder nutzt, die nur in den Einzel-Requests
// (nicht im voraggregierten Würfel) vorhanden sind.
func (f *Filter) NeedsDetail() bool {
	return f.Text != "" || f.Client != "" || f.Route != "" || f.UA != "" || f.MinDur > 0 || len(f.X) > 0
}

func (f *Filter) classOK(st int) bool {
	return f.Classes == 0 || f.Classes&allClasses == allClasses || f.Classes&(1<<statusClass(st)) != 0
}

// MatchDims prüft eine Dimensions-Kombination des Würfels (nur gültig, wenn !NeedsDetail()).
func (f *Filter) MatchDims(r *Dims) bool {
	if f.NoInt && r.Flags&FlagInternal != 0 || f.NoBots && r.Flags&FlagBot != 0 || f.NoDC && r.Flags&FlagDC != 0 {
		return false
	}
	if !f.classOK(int(r.Status)) || f.Status != 0 && int(r.Status) != f.Status {
		return false
	}
	return (f.Site == "" || r.Site == f.Site) && (f.Host == "" || strings.Contains(r.Site, f.Host)) &&
		(f.Domain == "" || InDomain(r.Site, f.Domain)) && (f.Router == "" || r.Router == f.Router) &&
		(f.Service == "" || r.Service == f.Service) && (f.Method == "" || r.Method == f.Method) &&
		(f.Pod == "" || r.Pod == f.Pod) && (f.Country == "" || r.CC == f.Country)
}

// MatchAccess prüft einen einzelnen Eintrag (Live-Stream).
func (f *Filter) MatchAccess(a *model.Access) bool {
	if f.NoInt && a.Internal || f.NoBots && a.Bot || f.NoDC && a.DC {
		return false
	}
	if !f.classOK(a.Status) || f.Status != 0 && a.Status != f.Status {
		return false
	}
	if f.Site != "" && a.Site != f.Site || f.Host != "" && !strings.Contains(a.Site, f.Host) ||
		f.Domain != "" && !InDomain(a.Site, f.Domain) || f.Router != "" && a.Router != f.Router ||
		f.Service != "" && a.Service != f.Service || f.Method != "" && a.Method != f.Method ||
		f.Pod != "" && a.Pod != f.Pod || f.Country != "" && a.CC != f.Country ||
		f.Client != "" && a.Client != f.Client || f.Route != "" && a.Route != f.Route ||
		f.UA != "" && a.UA != f.UA || a.Dur < f.MinDur {
		return false
	}
	for _, want := range f.X {
		ok := false
		for _, kv := range a.Extra {
			if kv.K == want.K && kv.V == want.V {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	if f.Text != "" {
		hit := func(s string) bool { return strings.Contains(strings.ToLower(s), f.Text) }
		if !(hit(a.Path) || hit(a.UA) || hit(a.Client) || hit(a.Host) || hit(a.CC) || hit(a.Service) ||
			hit(a.Router) || a.Status >= 100 && strings.Contains(strconv.Itoa(a.Status), f.Text)) {
			for _, kv := range a.Extra {
				if hit(kv.V) {
					return true
				}
			}
			return false
		}
	}
	return true
}

// compiled ist ein Filter, übersetzt in die Wörterbuch-Indizes eines Chunks.
type compiled struct {
	f                                         *Filter
	v                                         *View
	site, router, service, method, pod, cc    uint32
	client, route, ua                         uint32
	hasSite, hasRouter, hasService, hasMethod bool
	hasPod, hasCC, hasClient, hasRoute, hasUA bool
	minDur                                    float32
	x                                         [][2]uint32
	text, host, domain                        []bool // je Wörterbucheintrag: enthält den Suchtext bzw. Host-Teilstring, liegt in der Domain
	humanUA, asset, humanPath                 []bool // je Wörterbucheintrag: Nachweise für Filter.Human
	refKey                                    uint32 // Wörterbuchindex von refererField
	hasRef                                    bool
	refSite                                   map[uint32]string // Cache: Referer-Wert -> Site
	hdrs                                      []humanHdr
	statusText                                [1000]bool
	from, to                                  int64
}

// compile übersetzt den Filter; ok=false heißt: in diesem Chunk kann nichts passen.
func (f *Filter) compile(v *View, from, to int64) (*compiled, bool) {
	c := &compiled{f: f, v: v, minDur: float32(f.MinDur), from: from, to: to}
	ok := true
	set := func(s string, id *uint32, has *bool) {
		if s == "" {
			return
		}
		*has = true
		if i, found := v.lookup(s); found {
			*id = i
		} else {
			ok = false
		}
	}
	set(f.Site, &c.site, &c.hasSite)
	set(f.Router, &c.router, &c.hasRouter)
	set(f.Service, &c.service, &c.hasService)
	set(f.Method, &c.method, &c.hasMethod)
	set(f.Pod, &c.pod, &c.hasPod)
	set(f.Country, &c.cc, &c.hasCC)
	set(f.Client, &c.client, &c.hasClient)
	set(f.Route, &c.route, &c.hasRoute)
	set(f.UA, &c.ua, &c.hasUA)
	for _, kv := range f.X {
		k, ok1 := v.lookup(kv.K)
		val, ok2 := v.lookup(kv.V)
		if !ok1 || !ok2 {
			ok = false
		}
		c.x = append(c.x, [2]uint32{k, val})
	}
	if !ok {
		return nil, false
	}
	if f.Host != "" {
		c.host = make([]bool, len(v.Strs))
		for i, s := range v.Strs {
			c.host[i] = strings.Contains(s, f.Host)
		}
	}
	if f.Domain != "" {
		c.domain = make([]bool, len(v.Strs))
		for i, s := range v.Strs {
			c.domain[i] = InDomain(s, f.Domain)
		}
	}
	if f.Human {
		n := len(v.Strs)
		c.humanUA, c.asset, c.humanPath = make([]bool, n), make([]bool, n), make([]bool, n)
		for i, s := range v.Strs {
			c.humanUA[i], c.asset[i], c.humanPath[i] = f.humanUA(s), isAsset(s), f.inHumanPath(s)
		}
		c.refKey, c.hasRef = v.lookup(refererField)
		c.refSite = map[uint32]string{}
		for _, h := range f.HumanHeader {
			key, found := v.lookup("request_" + h.K)
			if h.K == "" || !found {
				continue
			}
			want, vals := strings.ToLower(h.V), make([]bool, n)
			for i, s := range v.Strs {
				vals[i] = s != "" && containsFold(s, want)
			}
			c.hdrs = append(c.hdrs, humanHdr{key, vals})
		}
	}
	if f.Text != "" {
		c.text = make([]bool, len(v.Strs))
		any := false
		for i, s := range v.Strs {
			if containsFold(s, f.Text) {
				c.text[i] = true
				any = true
			}
		}
		for st := range c.statusText {
			if st >= 100 && strings.Contains(strconv.Itoa(st), f.Text) {
				c.statusText[st] = true
				any = true
			}
		}
		if !any {
			return nil, false
		}
	}
	return c, true
}

// containsFold: Teilstring-Suche ohne Beachtung der Groß-/Kleinschreibung (needle ist klein).
func containsFold(s, needle string) bool {
	if len(needle) > len(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' || c >= 0x80 {
			return strings.Contains(strings.ToLower(s), needle)
		}
	}
	return strings.Contains(s, needle)
}

// humanHdr ist ein HumanHeader, übersetzt in Wörterbuch-Indizes: Feldname und je Eintrag,
// ob der Wert passt.
type humanHdr struct {
	key  uint32
	vals []bool
}

// evidence meldet, ob der Eintrag belegt, dass sein Client ein Mensch ist: App-User-Agent,
// passender Request-Header, nachgeladenes Asset oder ein Aufruf unter HumanPath, den die
// geladene Seite selbst gemacht hat (Referer derselben Site). Scraper rufen dagegen nur
// Seiten (z. B. /details/…) ab.
func (c *compiled) evidence(e *Entry) bool {
	if c.humanUA == nil {
		return false
	}
	if c.humanUA[e.UA] || c.asset[e.Route] {
		return true
	}
	if len(c.hdrs) > 0 {
		xs := c.v.extras(e)
		for i := 0; i < len(xs); i += 2 {
			for _, h := range c.hdrs {
				if xs[i] == h.key && h.vals[xs[i+1]] {
					return true
				}
			}
		}
	}
	if !c.humanPath[e.Route] || !c.hasRef {
		return false
	}
	xs := c.v.extras(e)
	for i := 0; i < len(xs); i += 2 {
		if xs[i] != c.refKey {
			continue
		}
		site, ok := c.refSite[xs[i+1]]
		if !ok {
			site = refererSite(c.v.Strs[xs[i+1]])
			c.refSite[xs[i+1]] = site
		}
		return site != "" && site == c.v.Strs[e.Site]
	}
	return false
}

func (c *compiled) match(e *Entry) bool {
	if e.Flags&flagDead != 0 || e.T < c.from || e.T >= c.to {
		return false
	}
	f := c.f
	if f.NoInt && e.Flags&FlagInternal != 0 || f.NoBots && e.Flags&FlagBot != 0 || f.NoDC && e.Flags&FlagDC != 0 {
		return false
	}
	if !f.classOK(int(e.Status)) || f.Status != 0 && int(e.Status) != f.Status {
		return false
	}
	if c.hasSite && e.Site != c.site || c.hasRouter && e.Router != c.router ||
		c.hasService && e.Service != c.service || c.hasMethod && e.Method != c.method ||
		c.hasPod && e.Pod != c.pod || c.hasCC && e.CC != c.cc ||
		c.hasClient && e.Client != c.client || c.hasRoute && e.Route != c.route ||
		c.hasUA && e.UA != c.ua || e.Dur < c.minDur {
		return false
	}
	if c.host != nil && !c.host[e.Site] || c.domain != nil && !c.domain[e.Site] {
		return false
	}
	if len(c.x) > 0 {
		xs := c.v.extras(e)
		for _, want := range c.x {
			ok := false
			for i := 0; i < len(xs); i += 2 {
				if xs[i] == want[0] && xs[i+1] == want[1] {
					ok = true
					break
				}
			}
			if !ok {
				return false
			}
		}
	}
	if c.text != nil {
		t := c.text
		if t[e.Path] || t[e.UA] || t[e.Client] || t[e.Host] || t[e.CC] || t[e.Service] || t[e.Router] ||
			c.statusText[e.Status] {
			return true
		}
		xs := c.v.extras(e)
		for i := 1; i < len(xs); i += 2 {
			if t[xs[i]] {
				return true
			}
		}
		return false
	}
	return true
}
