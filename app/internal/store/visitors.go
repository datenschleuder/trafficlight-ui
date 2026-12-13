package store

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"time"
)

// VisitorWindow ist ein Zeitfenster der Besucherzählung.
type VisitorWindow struct {
	From    int64 `json:"from"`
	To      int64 `json:"to"`
	Clipped bool  `json:"clipped,omitempty"` // Einzel-Requests fehlen für einen Teil des Fensters: Werte sind Untergrenzen
}

// VisitorCount enthält je Fenster die unterschiedlichen Client-IPs und Besucher
// (Client-IP + Plattform, siehe visitorKey) einer Domain.
type VisitorCount struct {
	Domain   string `json:"domain"`
	Clients  []int  `json:"clients"`
	Visitors []int  `json:"visitors"`
}

type Visitors struct {
	Windows []VisitorWindow `json:"windows"`
	Domains []VisitorCount  `json:"domains"`
	TookMs  float64         `json:"tookMs"`
}

// visitorSets: je Domain und Fenster Besucher-Schlüssel -> Nachweis (Filter.Human) erbracht.
type visitorSets []map[string]bool

func newVisitorSets(n int) visitorSets {
	s := make(visitorSets, n)
	for i := range s {
		s[i] = map[string]bool{}
	}
	return s
}

func (s visitorSets) add(i int, client string, human bool) {
	if old, ok := s[i][client]; !ok || human && !old {
		s[i][client] = human
	}
}

// MaxVisitorDomains begrenzt die Domains einer Abfrage (Bitmaske je Site).
const MaxVisitorDomains = 64

// AllDomains als Domain zählt alle Requests, die zu den übrigen Filtern passen (Gesamtsumme).
const AllDomains = "*"

// Visitors zählt unterschiedliche Clients je Domain (samt Subdomains) in mehreren Zeitfenstern
// mit einem einzigen Durchlauf über die Einzel-Requests. Mit f.Human zählen nur Clients mit
// Nachweis im jeweiligen Fenster.
func (s *Store) Visitors(ctx context.Context, f Filter, domains []string, windows [][2]int64) (*Visitors, error) {
	t0 := time.Now()
	out := &Visitors{Windows: make([]VisitorWindow, len(windows)), Domains: make([]VisitorCount, len(domains))}
	var lo, hi int64
	for i, w := range windows {
		from, to := s.clampWindow(w[0], w[1])
		out.Windows[i] = VisitorWindow{From: from, To: to}
		if i == 0 || from < lo {
			lo = from
		}
		hi = max(hi, to)
	}
	nw := len(windows)
	for i, d := range domains {
		out.Domains[i] = VisitorCount{Domain: d, Clients: make([]int, nw), Visitors: make([]int, nw)}
	}
	if len(domains) > MaxVisitorDomains {
		domains = domains[:MaxVisitorDomains]
		out.Domains = out.Domains[:MaxVisitorDomains]
	}
	if nw == 0 || len(domains) == 0 {
		return out, nil
	}

	plan := s.planScan(lo, hi)
	views, err := s.views(ctx, plan.hours)
	if err != nil {
		return nil, err
	}
	clipFrom := int64(0)
	if plan.clipped {
		clipFrom = plan.clipFrom
	}
	for i := range views {
		if v := &views[i]; v.Base > 0 && len(v.Ents) > 0 {
			clipFrom = max(clipFrom, v.Ents[0].T)
		}
	}
	for i := range out.Windows {
		out.Windows[i].Clipped = clipFrom > out.Windows[i].From
	}

	f.Domain = ""
	workers := min(len(views), max(1, runtime.GOMAXPROCS(0)))
	parts := make([]visitorSets, workers)
	jobs := make(chan *View)
	var wg sync.WaitGroup
	for w := range workers {
		parts[w] = newVisitorSets(len(domains) * nw)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for v := range jobs {
				if ctx.Err() == nil {
					scanVisitors(v, &f, max(lo, clipFrom), hi, domains, out.Windows, parts[w])
				}
			}
		}()
	}
	for i := range views {
		jobs <- &views[i]
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	all := newVisitorSets(len(domains) * nw)
	for _, p := range parts {
		for i, m := range p {
			for k, h := range m {
				all.add(i, k, h)
			}
		}
	}
	for di := range domains {
		for wi := range nw {
			n, ips := 0, map[string]bool{}
			for k, h := range all[di*nw+wi] {
				ip := k[:strings.IndexByte(k, 0)]
				ips[ip] = ips[ip] || h
				if h {
					n++
				}
			}
			out.Domains[di].Visitors[wi] = n
			for _, h := range ips {
				if h {
					out.Domains[di].Clients[wi]++
				}
			}
		}
	}
	out.TookMs = float64(time.Since(t0).Microseconds()) / 1000
	return out, nil
}

func scanVisitors(v *View, f *Filter, from, to int64, domains []string, windows []VisitorWindow, sets visitorSets) {
	c, ok := f.compile(v, from, to)
	if !ok {
		return
	}
	// Passende Domains je Wörterbucheintrag (Bitmaske) erst bei Bedarf bestimmen.
	dom := make([]uint64, len(v.Strs))
	known := make([]bool, len(v.Strs))
	keys := map[uint64]string{} // Client<<32 | UA -> visitorKey
	nw := len(windows)
	for i := range v.Ents {
		e := &v.Ents[i]
		if !c.match(e) {
			continue
		}
		if !known[e.Site] {
			known[e.Site] = true
			for j, d := range domains {
				if d == AllDomains || InDomain(v.Strs[e.Site], d) {
					dom[e.Site] |= 1 << j
				}
			}
		}
		mask := dom[e.Site]
		if mask == 0 {
			continue
		}
		human := !f.Human || c.evidence(e)
		ck := uint64(e.Client)<<32 | uint64(e.UA)
		key, ok := keys[ck]
		if !ok {
			key = visitorKey(v.Strs[e.Client], v.Strs[e.UA])
			keys[ck] = key
		}
		for wi, w := range windows {
			if e.T < w.From || e.T >= w.To {
				continue
			}
			for di := range domains {
				if mask&(1<<di) != 0 {
					sets.add(di*nw+wi, key, human)
				}
			}
		}
	}
}
