package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"reflect"
	"testing"
)

// golden.json.gz — ответы прежнего сервера на Python (снято 24.12.2026 при
// переносе на Go): ссылки, селекторы форматов, постобработка, отрезки, имена.
type golden struct {
	URLs []struct {
		U, Canonical, Host string
		YT, List           any
	}
	Formats []struct {
		In struct {
			Kind, Height, ACodec, VCodec, VAudio, ALang string
			Portrait                                    bool
			Duration                                    float64
			SizeCap                                     bool `json:"size_cap"`
		}
		Out goldenFormat
	}
	Features []struct {
		Kind, Sel string
		Extra     json.RawMessage
		Features  map[string]bool
		Out       struct {
			goldenFormat
			Bundle bool
		}
	}
	IDs []struct {
		ID, C string
		goldenFormat
	}
	Clips []struct {
		A, B  string
		R     []*float64
		Label string
		Err   bool
	}
	Names []struct{ T, N string }
}

type goldenFormat struct {
	Sel, Label, Err string
	Extra           any
}

func loadGolden(t *testing.T) golden {
	t.Helper()
	raw, err := os.ReadFile("testdata/golden.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	z, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if raw, err = io.ReadAll(z); err != nil {
		t.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	if len(g.URLs) == 0 || len(g.Formats) == 0 || len(g.Features) == 0 || len(g.IDs) == 0 || len(g.Clips) == 0 || len(g.Names) == 0 {
		t.Fatal("эталон неполный")
	}
	return g
}

// plain — значение, как его увидит исполнитель: после JSON.
func plain(v any) any {
	raw, _ := json.Marshal(v)
	var out any
	_ = json.Unmarshal(raw, &out)
	return out
}

func testConfig(t *testing.T) *Config {
	t.Helper()
	t.Setenv("YTG_DOWNLOAD_DIR", t.TempDir())
	t.Setenv("YTG_DATA_DIR", t.TempDir())
	t.Setenv("YTG_MIN_FREE_DISK_MB", "1")
	t.Setenv("YTG_VAAPI_DEVICE", "")
	t.Setenv("YTG_WARM_JOBS", "0")
	return loadConfig()
}

func TestGoldenURLs(t *testing.T) {
	for _, u := range loadGolden(t).URLs {
		// Строки без хоста Python собирал в «https:abc»; здесь они не меняются.
		if got := canonicalURL(u.U); got != u.Canonical && u.Canonical != "ERR" && u.Host != "?" {
			t.Errorf("canonicalURL(%q)\n  = %q\n  ≠ %q", u.U, got, u.Canonical)
		}
		if got := isYouTube(u.U); u.YT != "ERR" && got != u.YT {
			t.Errorf("isYouTube(%q) = %v", u.U, got)
		}
		if got := isYouTubeList(u.U); u.List != "ERR" && got != u.List {
			t.Errorf("isYouTubeList(%q) = %v", u.U, got)
		}
		if got := hostOf(u.U); got != u.Host {
			t.Errorf("hostOf(%q) = %q ≠ %q", u.U, got, u.Host)
		}
	}
}

func sameFormat(t *testing.T, what any, want goldenFormat, sel string, extra extraOpts, label string, err error) {
	t.Helper()
	if err != nil || want.Err != "" {
		if err == nil || err.Error() != want.Err {
			t.Errorf("%+v: ошибка %v ≠ %q", what, err, want.Err)
		}
		return
	}
	if sel != want.Sel || label != want.Label || !reflect.DeepEqual(plain(extra), want.Extra) {
		t.Errorf("%+v:\n  %s | %v | %s\n≠ %s | %v | %s", what, sel, plain(extra), label, want.Sel, want.Extra, want.Label)
	}
}

func TestGoldenFormats(t *testing.T) {
	c := testConfig(t)
	c.MaxFilesizeMB = 2048
	g := loadGolden(t)
	for _, f := range g.Formats {
		q := formatChoice{Kind: f.In.Kind, Height: f.In.Height, ACodec: f.In.ACodec, VCodec: f.In.VCodec,
			VAudio: f.In.VAudio, ALang: f.In.ALang, Portrait: f.In.Portrait, Duration: f.In.Duration, SizeCap: f.In.SizeCap}
		sel, extra, label, err := c.buildFormat(q)
		sameFormat(t, q, f.Out, sel, extra, label, err)
	}
	for _, i := range g.IDs {
		sel, extra, label, err := buildFromFormatID(i.ID, i.C)
		sameFormat(t, i.ID+" "+i.C, i.goldenFormat, sel, extra, label, err)
	}
}

func TestGoldenFeatures(t *testing.T) {
	for _, f := range loadGolden(t).Features {
		var raw map[string]json.RawMessage
		_ = json.Unmarshal(f.Extra, &raw)
		in := extraOpts{}
		for k, v := range raw {
			if k == "postprocessors" {
				var pps []map[string]any
				_ = json.Unmarshal(v, &pps)
				in[k] = pps
				continue
			}
			var x any
			_ = json.Unmarshal(v, &x)
			in[k] = x
		}
		before := plain(in)
		sel, extra, label, bundle := applyFeatures(f.Sel, in, f.Features, f.Kind)
		sameFormat(t, f.Features, f.Out.goldenFormat, sel, extra, label, nil)
		if bundle != f.Out.Bundle {
			t.Errorf("%v: bundle = %v", f.Features, bundle)
		}
		if !reflect.DeepEqual(before, plain(in)) {
			t.Errorf("%v: исходные опции изменены", f.Features)
		}
	}
}

func TestGoldenClipsAndNames(t *testing.T) {
	g := loadGolden(t)
	for _, c := range g.Clips {
		got, err := parseClip(c.A, c.B)
		if (err != nil) != c.Err {
			t.Errorf("parseClip(%q, %q): ошибка %v", c.A, c.B, err)
			continue
		}
		if err != nil {
			continue
		}
		if (got == nil) != (c.R == nil) {
			t.Errorf("parseClip(%q, %q) = %v ≠ %v", c.A, c.B, got, c.R)
			continue
		}
		if got != nil && (got.Start != *c.R[0] || !reflect.DeepEqual(got.End, c.R[1]) || got.label() != c.Label) {
			t.Errorf("parseClip(%q, %q) = %s ≠ %s", c.A, c.B, got.label(), c.Label)
		}
	}
	for _, n := range g.Names {
		if got := prettyFilename(n.T, ".mp4"); got != n.N {
			t.Errorf("prettyFilename(%q) = %q ≠ %q", n.T, got, n.N)
		}
	}
}
