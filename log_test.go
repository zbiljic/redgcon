package redgcon

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

// counter counts how often it is formatted.
type counter struct{ n *int }

func (c counter) String() string { *c.n++; return "counted" }

func TestGnetLogger(t *testing.T) {
	var buf bytes.Buffer
	h := slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelInfo,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	})
	g := gnetLogger{slog.New(h)}

	var formatted int
	g.Debugf("debug %v", counter{&formatted})
	g.Infof("info %d", 1)
	g.Warnf("warn %d", 2)
	g.Errorf("error %d", 3)
	g.Fatalf("fatal %d", 4)

	want := strings.Join([]string{
		`level=INFO msg="info 1" component=gnet`,
		`level=WARN msg="warn 2" component=gnet`,
		`level=ERROR msg="error 3" component=gnet`,
		`level=ERROR msg="fatal 4" component=gnet`,
	}, "\n") + "\n"
	if buf.String() != want {
		t.Errorf("logged:\n%s\nwant:\n%s", buf.String(), want)
	}
	if formatted != 0 {
		t.Errorf("a message below the logger's level was formatted %d times", formatted)
	}
}

func TestGnetLoggerDebug(t *testing.T) {
	var buf bytes.Buffer
	g := gnetLogger{slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))}
	g.Debugf("debug %d", 1)
	if !strings.Contains(buf.String(), `level=DEBUG msg="debug 1" component=gnet`) {
		t.Errorf("logged %q", buf.String())
	}
}
