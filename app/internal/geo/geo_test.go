package geo

import (
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"
)

func write(t *testing.T, name, content string, zip bool) string {
	t.Helper()
	data := []byte(content)
	if zip {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		zw.Write(data)
		zw.Close()
		data = buf.Bytes()
	}
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCountry(t *testing.T) {
	db, err := Load(write(t, "cc.csv.gz", "1.0.0.0,1.0.0.255,AU\n5.0.0.0,5.0.255.255,DE\n2a01:4f8::,2a01:4f8:ffff:ffff:ffff:ffff:ffff:ffff,DE\n", true))
	if err != nil || db.Ranges() != 3 {
		t.Fatalf("Load: %v, %d Bereiche", err, db.Ranges())
	}
	for ip, want := range map[string]string{"1.0.0.7": "AU", "5.0.3.4": "DE", "::ffff:5.0.3.4": "DE", "2a01:4f8:1::1": "DE",
		"[2a01:4f8:1::1]": "DE", "9.9.9.9": "??", "2a02::1": "??", "10.1.2.3": "LAN", "x": "??", "": "", "-": ""} {
		if got := db.Lookup(ip); got != want {
			t.Errorf("Lookup(%q) = %q, erwartet %q", ip, got, want)
		}
	}
	if (*DB)(nil).Lookup("1.0.0.7") != "" {
		t.Error("nil-DB muss \"\" liefern")
	}
}

func TestHosting(t *testing.T) {
	// Unsortiert, Namen mit Kommas und Anführungszeichen wie im Original.
	csv := `2a01:4f8::,2a01:4f8:ffff:ffff:ffff:ffff:ffff:ffff,24940,"Hetzner Online GmbH"
5.9.0.0,5.9.255.255,24940,"Hetzner Online GmbH"
1.0.0.0,1.0.0.255,13335,"Cloudflare, Inc."
3.0.0.0,3.1.255.255,16509,"Amazon.com, Inc."
91.64.0.0,91.67.255.255,31334,"Vodafone Deutschland GmbH"
77.0.0.0,77.0.0.255,64500,"LLC ""Beispiel, Hosting"""
kaputt
`
	asns, err := HostingASNs("AS64500, -16509")
	if err != nil {
		t.Fatal(err)
	}
	h, err := LoadHosting(write(t, "asn.csv", csv, false), asns)
	if err != nil || h.Ranges() != 3 {
		t.Fatalf("LoadHosting: %v, %d Bereiche", err, h.Ranges())
	}
	for ip, want := range map[string]bool{"5.9.1.2": true, "5.9.255.255": true, "5.10.0.0": false, "5.8.255.255": false,
		"::ffff:5.9.1.2": true, "2a01:4f8:c0:1::2": true, "[2a01:4f8:c0:1::2]": true, "2a01:4f9::1": false,
		"77.0.0.9": true, "3.0.0.1": false, "1.0.0.1": false, "91.64.1.2": false, "10.0.0.1": false, "x": false, "": false, "-": false} {
		for range 2 { // zweiter Durchlauf aus dem Cache
			if got := h.Lookup(ip); got != want {
				t.Errorf("Lookup(%q) = %v, erwartet %v", ip, got, want)
			}
		}
	}
	if (*Hosting)(nil).Lookup("5.9.1.2") || (*Hosting)(nil).Ranges() != 0 {
		t.Error("nil-Hosting muss false liefern")
	}
	if _, err := LoadHosting(write(t, "leer.csv", "1.0.0.0,1.0.0.255,13335,\"Cloudflare, Inc.\"\n", false), asns); err == nil {
		t.Error("Datei ohne passende Bereiche muss einen Fehler liefern")
	}
	if _, err := HostingASNs("abc"); err == nil {
		t.Error("ungültige AS-Nummer muss einen Fehler liefern")
	}
	def, _ := HostingASNs("")
	if !def[24940] || !def[16509] || def[13335] {
		t.Error("eingebaute Liste: Hetzner/Amazon erwartet, Cloudflare nicht")
	}
}
