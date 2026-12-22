package store

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"traefikgui/internal/model"
)

func TestDaily(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx := context.Background()
	loc, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	s := newStore(t, mr, 1_000_000, t0)
	s.cfg.Location = loc
	end := s.dayStart(t0, 0)
	start := s.dayStart(t0, -1)
	now := end.Add(5 * time.Minute)
	s.now = func() time.Time { return now }

	const (
		chrome = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/141.0.0.0"
		app    = "PlayMe-iOS/1.1 (iPhone)"
	)
	var items []Item
	add := func(ts time.Time, client, host, route, ua string, status int, dc bool) {
		line, _ := json.Marshal(map[string]any{"StartUTC": ts.Format(time.RFC3339Nano), "Duration": 0,
			"ClientHost": client, "RequestHost": host, "RequestMethod": "GET", "RequestPath": route,
			"RequestProtocol": "HTTP/2.0", "DownstreamStatus": status, "RouterName": "web@kubernetescrd", "request_User-Agent": ua})
		_, m := model.Decode(string(line), nil)
		a := model.NewAccess(m, "p", "DE", ts.UnixMilli())
		a.DC = dc
		items = append(items, Item{Key: "p", TS: ts.UnixNano(), Access: a, Raw: string(line)})
	}
	add(start.Add(-time.Second), "9.9.9.9", "a.de", "/x.js", chrome, 200, false) // Tag davor
	add(start, "1.1.1.1", "a.de", "/", chrome, 200, false)                       // Nachweis folgt Stunden später
	add(start.Add(9*time.Hour), "1.1.1.1", "www.a.de", "/x.js", chrome, 200, false)
	add(start.Add(9*time.Hour), "1.1.1.1", "b.de", "/x.js", chrome, 304, false) // zweiter Host, gleicher Besucher
	add(start.Add(9*time.Hour), "1.1.1.1", "api.de", "/v1", chrome, 200, false) // Nachweis von anderem Host
	add(start.Add(9*time.Hour), "3.3.3.3", "api.de", "/v1", chrome, 200, false)
	add(start.Add(10*time.Hour), "2.2.2.2", "a.de", "/api", app, 200, false)
	add(start.Add(11*time.Hour), "3.3.3.3", "a.de", "/", chrome, 200, false)     // ohne Nachweis
	add(start.Add(11*time.Hour), "4.4.4.4", "a.de", "/x.js", chrome, 200, true)  // Rechenzentrum
	add(start.Add(11*time.Hour), "5.5.5.5", "a.de", "/x.js", chrome, 404, false) // Fehler
	add(end.Add(-time.Second), "6.6.6.6", "a.de", "/x.js", chrome, 200, false)
	add(end, "7.7.7.7", "a.de", "/x.js", chrome, 200, false) // Folgetag
	ingest(t, s, items)

	get := func() []DailyStats {
		t.Helper()
		d, err := s.Daily(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return d.Days
	}
	s.runDaily(ctx, map[string]bool{})
	for _, d := range get() {
		if d.Day == start.Format(dayFormat) {
			t.Fatal("Tag schon vor Ablauf der Wartezeit berechnet")
		}
	}
	now = end.Add(dailyDelay)
	s.runDaily(ctx, map[string]bool{})
	days := get()
	if len(days) == 0 || days[0].Day != start.Format(dayFormat) {
		t.Fatalf("Tage: %+v", days)
	}
	if got := fmt.Sprint(days[0].Visitors, days[0].Requests, days[0].Hosts); got != "3 6 [{a.de 3 4} {api.de 1 1} {b.de 1 1}]" {
		t.Errorf("Auswertung: %s", got)
	}
	if n := s.cachedEntries.Load(); n != 0 {
		t.Errorf("Tagesauswertung belegt den Detail-Cache: %d", n)
	}

	// Ein gespeicherter Tag wird nicht neu berechnet.
	computed := days[0].Computed
	now = now.Add(time.Hour)
	s.runDaily(ctx, map[string]bool{})
	if d := get(); d[0].Computed != computed {
		t.Error("Tag wurde erneut berechnet")
	}

	// Fehlt eine Stunde, darf kein zu kleiner Wert gespeichert werden.
	mr.HDel("tg:daily", start.Format(dayFormat))
	if err := s.dropRawHour(ctx, start.UnixMilli()/hourMs); err != nil {
		t.Fatal(err)
	}
	skip := map[string]bool{}
	s.runDaily(ctx, skip)
	for _, d := range get() {
		if d.Day == start.Format(dayFormat) {
			t.Errorf("unvollständiger Tag gespeichert: %+v", d)
		}
	}
	if !skip[start.Format(dayFormat)] {
		t.Error("unvollständiger Tag nicht gemerkt")
	}
}
