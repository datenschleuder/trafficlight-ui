package geo

import (
	"cmp"
	"fmt"
	"net/netip"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// hostingASNs sind die Netze großer Hoster und Cloud-Anbieter. Von dort kommen
// Server, Scraper, VPNs und Proxys, aber kaum Privatanschlüsse. CDNs und Relays
// (Cloudflare, Akamai, Fastly) fehlen bewusst: über sie laufen echte Besucher.
var hostingASNs = []uint32{
	16509, 14618, 8987, // Amazon
	15169, 396982, // Google
	8075, 8068, 8069, // Microsoft
	31898,                // Oracle
	36351,                // IBM Cloud
	45102, 37963, 134963, // Alibaba
	45090, 132203, // Tencent
	136907, 55990, // Huawei
	396986,                                // Bytedance
	135377, 132839, 138915, 133199, 55933, // UCloud, Power Line, Kaopu, SonderCloud, Cloudie
	24940, 213230, 212317, // Hetzner
	16276,         // OVH
	14061, 393406, // DigitalOcean
	63949,        // Akamai Connected Cloud (Linode)
	20473,        // Vultr
	12876, 21409, // Scaleway, Ikoula
	51167, 40021, 141995, // Contabo
	8560, 6724, // IONOS, Strato
	197540, 61157, 34549, 29066, 20773, 34788, // netcup, PlusServer, meerfarbig, velia, Host Europe, NMM
	60781, 28753, 30633, 59253, // Leaseweb
	49981, 50673, 43350, 57043, // WorldStream, Serverius, NForce, Hostkey
	9009, 60068, 212238, // M247, Datacamp
	62240, 42831, 13213, // Clouvider, UK Dedicated Servers, UK2
	29802, 61317, // Hivelocity
	36352, 54290, // HostPapa (ColoCrossing)
	53667, 19318, 55286, 62904, 40676, 35916, // FranTech, Interserver, ServerMania, Eonix, Psychz, Multacom
	23470, 11878, 33182, 46844, 33387, // ReliableSite, tzulo, HostDime, Sharktech, Nocix
	7979, 33070, 19994, 36007, 40509, // Servers.com, Rackspace, Kamatera, Fly.io
	396356, 54825, 16125, 202053, // Latitude.sh, Equinix Metal, Cherry Servers, UpCloud
	46606, 26496, 398101, 32244, 22612, 47583, 31034, // Unified Layer, GoDaddy, Liquid Web, Namecheap, Hostinger, Aruba
	25820, 21859, 199524, 137409, 399629, // IT7, Zenlayer, G-Core, GSL, BL Networks
	203020, 207990, // HostRoyale
	3223, 51852, 200019, 202425, // Voxility, Private Layer, AlexHost, IP Volume
	49505, 197695, 9123, 14576, 210644, 216246, // Selectel, REG.RU, Timeweb, Hosting Solution, Aeza
	9370, 7506, // Sakura, GMO
	36459, 398324, 211298, // GitHub, Censys, Driftnet
}

// HostingASNs liefert die eingebaute Liste, angepasst durch spec: durch Komma oder
// Leerzeichen getrennte AS-Nummern, "-" davor entfernt eine Nummer aus der Liste.
func HostingASNs(spec string) (map[uint32]bool, error) {
	set := make(map[uint32]bool, len(hostingASNs))
	for _, n := range hostingASNs {
		set[n] = true
	}
	for _, tok := range strings.FieldsFunc(spec, func(r rune) bool { return r == ',' || r == ' ' }) {
		num, remove := strings.CutPrefix(tok, "-")
		num = strings.TrimPrefix(strings.ToUpper(num), "AS")
		n, err := strconv.ParseUint(num, 10, 32)
		if err != nil || n == 0 {
			return set, fmt.Errorf("ungültige AS-Nummer %q", tok)
		}
		if remove {
			delete(set, uint32(n))
		} else {
			set[uint32(n)] = true
		}
	}
	return set, nil
}

type v4range struct{ start, end uint32 }

// Hosting kennt die IP-Bereiche der Rechenzentrums-Netze. Ein nil-*Hosting liefert
// stets false.
type Hosting struct {
	v4 []v4range
	v6 []v6range

	mu    sync.Mutex
	cache map[string]bool
}

// LoadHosting liest die DB-IP-ASN-Lite-CSV (start,end,asn,name), optional
// gzip-komprimiert, und behält nur die Bereiche der angegebenen AS-Nummern.
func LoadHosting(path string, asns map[uint32]bool) (*Hosting, error) {
	h := &Hosting{cache: map[string]bool{}}
	err := readLines(path, func(line string) {
		parts := strings.SplitN(line, ",", 4) // der Name kann Kommas enthalten
		if len(parts) < 3 {
			return
		}
		n, err := strconv.ParseUint(parts[2], 10, 32)
		if err != nil || !asns[uint32(n)] {
			return
		}
		a, err1 := netip.ParseAddr(parts[0])
		b, err2 := netip.ParseAddr(parts[1])
		if err1 != nil || err2 != nil || a.Is4() != b.Is4() {
			return
		}
		if a.Is4() {
			h.v4 = append(h.v4, v4range{v4num(a), v4num(b)})
		} else {
			var r v6range
			r.startHi, r.startLo = v6num(a)
			r.endHi, r.endLo = v6num(b)
			h.v6 = append(h.v6, r)
		}
	})
	if err != nil {
		return nil, err
	}
	if len(h.v4) == 0 && len(h.v6) == 0 {
		return nil, fmt.Errorf("%s enthält keine Bereiche der Rechenzentrums-Netze", path)
	}
	slices.SortFunc(h.v4, func(x, y v4range) int { return cmp.Compare(x.start, y.start) })
	slices.SortFunc(h.v6, func(x, y v6range) int {
		return cmp.Or(cmp.Compare(x.startHi, y.startHi), cmp.Compare(x.startLo, y.startLo))
	})
	return h, nil
}

// Ranges liefert die Anzahl geladener Bereiche.
func (h *Hosting) Ranges() int {
	if h == nil {
		return 0
	}
	return len(h.v4) + len(h.v6)
}

// Lookup meldet, ob die IP zu einem Rechenzentrums-Netz gehört.
func (h *Hosting) Lookup(ip string) bool {
	if h == nil || ip == "" || ip == "-" {
		return false
	}
	h.mu.Lock()
	if dc, ok := h.cache[ip]; ok {
		h.mu.Unlock()
		return dc
	}
	h.mu.Unlock()
	dc := h.lookup(ip)
	h.mu.Lock()
	if len(h.cache) > 200_000 {
		h.cache = map[string]bool{}
	}
	h.cache[strings.Clone(ip)] = dc // ip verweist ggf. in eine ganze Logzeile
	h.mu.Unlock()
	return dc
}

func (h *Hosting) lookup(ip string) bool {
	addr, err := netip.ParseAddr(strings.Trim(ip, "[]"))
	if err != nil {
		return false
	}
	addr = addr.Unmap().WithZone("")
	if addr.Is4() {
		n := v4num(addr)
		i := sort.Search(len(h.v4), func(i int) bool { return h.v4[i].start > n }) - 1
		return i >= 0 && n <= h.v4[i].end
	}
	hi, lo := v6num(addr)
	return find6(h.v6, hi, lo) != nil
}
