package store

import (
	"context"
	"encoding/json"
	"errors"
	"hash/maphash"
	"sort"
	"time"

	"traefikgui/internal/model"
)

const (
	dailyDelay    = 10 * time.Minute // Abstand zu Mitternacht, damit späte Logzeilen noch mitzählen
	dailyStart    = 2 * time.Minute  // nach dem Start erst die versäumten Logzeilen einlesen lassen
	dailyEvery    = 5 * time.Minute
	dailyBlock    = 20_000 // Einträge, die gleichzeitig dekodiert im Speicher liegen
	dailyMaxHosts = 200
	dayFormat     = "2006-01-02"
)

// errDayIncomplete: Einzel-Requests des Tages wurden bereits (teilweise) verworfen.
var errDayIncomplete = errors.New("Einzel-Requests unvollständig")

// dailyFilter legt fest, was in der Tagesauswertung als echter Benutzer gilt: wie „nur echte
// Besucher“ in der GUI (HUMAN_UA, HUMAN_HDR), ohne Bots, Rechenzentren, interne Router und Fehler.
var dailyFilter = Filter{
	NoInt: true, NoBots: true, NoDC: true, Classes: 1<<2 | 1<<3,
	Human: true, HumanUA: []string{"PlayMe"}, HumanHeader: []model.KV{{K: "X-Client", V: "pwa"}},
}

// DailyHost: echte Besucher eines Hosts und deren Requests an einem Tag.
type DailyHost struct {
	Host     string `json:"host"`
	Visitors int    `json:"visitors"`
	Requests int    `json:"requests"`
}

// DailyStats ist die einmalig berechnete Auswertung eines Kalendertags. Visitors und
// Requests zählen über alle Hosts, jeden Besucher nur einmal.
type DailyStats struct {
	Day      string      `json:"day"`
	Computed int64       `json:"computed"`
	Visitors int         `json:"visitors"`
	Requests int         `json:"requests"`
	Hosts    []DailyHost `json:"hosts"`
}

type Daily struct {
	TZ   string       `json:"tz"`
	Next int64        `json:"next"` // nächste planmäßige Berechnung
	Days []DailyStats `json:"days"` // neueste zuerst
}

func (s *Store) dayStart(t time.Time, offset int) time.Time {
	y, m, d := t.In(s.cfg.Location).Date()
	return time.Date(y, m, d+offset, 0, 0, 0, 0, s.cfg.Location)
}

func (s *Store) dailyMinDay() string {
	return s.now().Add(-s.cfg.Retention).In(s.cfg.Location).Format(dayFormat)
}

// Daily liefert die gespeicherten Tagesauswertungen.
func (s *Store) Daily(ctx context.Context) (*Daily, error) {
	vals, err := s.rdb.HGetAll(ctx, s.key("daily")).Result()
	if err != nil {
		return nil, err
	}
	now := s.now()
	next := s.dayStart(now, 0).Add(dailyDelay)
	if !next.After(now) {
		next = s.dayStart(now, 1).Add(dailyDelay)
	}
	out := &Daily{TZ: s.cfg.Location.String(), Next: next.UnixMilli(), Days: []DailyStats{}}
	minDay := s.dailyMinDay()
	for day, v := range vals {
		var d DailyStats
		if day >= minDay && json.Unmarshal([]byte(v), &d) == nil {
			out.Days = append(out.Days, d)
		}
	}
	sort.Slice(out.Days, func(i, j int) bool { return out.Days[i].Day > out.Days[j].Day })
	return out, nil
}

func (s *Store) dailyLoop(ctx context.Context) {
	skip := map[string]bool{}
	timer := time.NewTimer(dailyStart)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			s.runDaily(ctx, skip)
			timer.Reset(dailyEvery)
		}
	}
}

// runDaily berechnet alle abgeschlossenen Tage, die noch fehlen und deren Einzel-Requests
// vorliegen. Bereits gespeicherte Tage werden nie neu berechnet; skip merkt sich Tage, die
// sich nicht mehr vollständig berechnen lassen.
func (s *Store) runDaily(ctx context.Context, skip map[string]bool) {
	have, err := s.rdb.HKeys(ctx, s.key("daily")).Result()
	if err != nil {
		s.log.Warn("Tagesauswertung: Redis nicht lesbar", "err", err)
		return
	}
	done, minDay := map[string]bool{}, s.dailyMinDay()
	for _, day := range have {
		done[day] = true
		if day < minDay {
			s.rdb.HDel(ctx, s.key("daily"), day)
		}
	}
	now := s.now()
	rawFrom := s.rawFrom.Load()
	for i := -1; ctx.Err() == nil; i-- {
		from, to := s.dayStart(now, i), s.dayStart(now, i+1)
		day := from.Format(dayFormat)
		if floorDiv(from.UnixMilli(), hourMs) < rawFrom || day < minDay {
			return // ab hier fehlen Einzel-Requests
		}
		if done[day] || skip[day] || now.Before(to.Add(dailyDelay)) {
			continue
		}
		t0 := time.Now()
		d, err := s.computeDay(ctx, from, to)
		if errors.Is(err, errDayIncomplete) {
			skip[day] = true
			s.log.Warn("Tagesauswertung nicht möglich: Einzel-Requests bereits verworfen", "tag", day)
			continue
		}
		var body []byte
		if err == nil {
			body, err = json.Marshal(d)
		}
		if err == nil {
			err = s.rdb.HSet(ctx, s.key("daily"), day, body).Err()
		}
		if err != nil {
			s.log.Warn("Tagesauswertung fehlgeschlagen, neuer Versuch folgt", "tag", day, "err", err)
			return
		}
		s.log.Info("Tagesauswertung berechnet", "tag", day, "besucher", d.Visitors, "hosts", len(d.Hosts), "dauer", time.Since(t0).Round(time.Millisecond).String())
	}
}

type dailyKey struct {
	visitor uint64 // Hash von visitorKey: hält auch Tage mit vielen Besuchern klein
	host    uint32
}

// dailyScan sammelt Requests je Besucher und Host über beliebig viele Blöcke. Der Nachweis
// gilt für den ganzen Tag und alle Hosts: reine API-Hosts liefern selbst keine Assets.
type dailyScan struct {
	from, to int64
	seed     maphash.Seed
	hostID   map[string]uint32
	hosts    []string
	reqs     map[dailyKey]int
	human    map[uint64]bool
}

func (d *dailyScan) add(v *View) {
	c, ok := dailyFilter.compile(v, d.from, d.to)
	if !ok {
		return
	}
	keys := map[uint64]uint64{} // Client<<32 | UA -> Besucher
	for i := range v.Ents {
		e := &v.Ents[i]
		if !c.match(e) || v.Strs[e.Site] == "" {
			continue
		}
		ck := uint64(e.Client)<<32 | uint64(e.UA)
		vk, ok := keys[ck]
		if !ok {
			vk = maphash.String(d.seed, visitorKey(v.Strs[e.Client], v.Strs[e.UA]))
			keys[ck] = vk
		}
		host, ok := d.hostID[v.Strs[e.Site]]
		if !ok {
			host = uint32(len(d.hosts))
			d.hosts = append(d.hosts, v.Strs[e.Site])
			d.hostID[v.Strs[e.Site]] = host
		}
		d.reqs[dailyKey{vk, host}]++
		if c.evidence(e) {
			d.human[vk] = true
		}
	}
}

func (d *dailyScan) result() *DailyStats {
	hosts := make([]DailyHost, len(d.hosts))
	out := &DailyStats{Visitors: len(d.human), Hosts: []DailyHost{}}
	for k, n := range d.reqs {
		if d.human[k.visitor] {
			hosts[k.host].Visitors++
			hosts[k.host].Requests += n
			out.Requests += n
		}
	}
	for i, h := range hosts {
		if h.Visitors > 0 {
			h.Host = d.hosts[i]
			out.Hosts = append(out.Hosts, h)
		}
	}
	sort.Slice(out.Hosts, func(i, j int) bool {
		a, b := out.Hosts[i], out.Hosts[j]
		if a.Visitors != b.Visitors {
			return a.Visitors > b.Visitors
		}
		return a.Host < b.Host
	})
	out.Hosts = out.Hosts[:min(len(out.Hosts), dailyMaxHosts)]
	return out
}

// computeDay wertet die Einzel-Requests eines Tages blockweise aus. Ein Tag kann größer als
// das Detail-Budget sein und soll den Detail-Cache nicht verdrängen, deshalb nicht über chunk.
func (s *Store) computeDay(ctx context.Context, from, to time.Time) (*DailyStats, error) {
	d := &dailyScan{from: from.UnixMilli(), to: to.UnixMilli(), seed: maphash.MakeSeed(),
		hostID: map[string]uint32{}, reqs: map[dailyKey]int{}, human: map[uint64]bool{}}
	var rec model.Record
	var acc model.Access
	for h := floorDiv(d.from, hourMs); h <= floorDiv(d.to-1, hourMs); h++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		want := s.totals[h]
		s.mu.Unlock()
		if want == 0 {
			continue
		}
		block, read := newChunk(h), int64(0)
		flush := func() {
			v := block.view()
			d.add(&v)
			block = newChunk(h)
		}
		if _, err := s.readHour(ctx, h, 1<<40, func(line string) {
			if line == "" {
				return // nicht lesbare Zeile, siehe readHour
			}
			read++
			var kind model.Kind
			if kind, rec = model.Decode(line, rec); kind != model.KindAccess {
				return
			}
			model.FillAccess(&acc, rec, "", "", 0)
			block.add(&acc)
			if len(block.ents) >= dailyBlock {
				flush()
			}
		}); err != nil {
			return nil, err
		}
		if read < want-want/100 { // Spielraum für einzelne nach einem Absturz fehlende Zeilen
			return nil, errDayIncomplete
		}
		flush()
	}
	out := d.result()
	out.Day, out.Computed = from.Format(dayFormat), s.nowMs()
	return out, nil
}
