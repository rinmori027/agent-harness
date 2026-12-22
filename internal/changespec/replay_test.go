package changespec

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReplayProxyObservations(t *testing.T) {
	for _, change := range []bool{true, false} {
		run := 0
		report, err := Replay(func(candidate bool) (Observation, error) {
			run++
			svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprintf(w, `{"clock":%d,"changed":%t}`, run, candidate && change)
			}))
			defer svc.Close()
			proxy, err := StartRecordingProxy(svc.URL)
			if err != nil {
				return Observation{}, err
			}
			defer proxy.Close()
			resp, err := http.Get(proxy.URL() + "/balance")
			if err != nil {
				return Observation{}, err
			}
			resp.Body.Close()
			return Observation{Clauses: []ClauseResult{{ClauseID: "balance", Exchanges: proxy.Recorded()}}}, nil
		})
		if err != nil || change != (len(report.Differences) > 0) || strings.Contains(strings.Join(report.Differences, " "), "clock") {
			t.Fatalf("change=%v err=%v diff=%v", change, err, report.Differences)
		}
	}
}
