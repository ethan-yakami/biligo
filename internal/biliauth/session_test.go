package biliauth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestEnrichBrowserCookieFetchesMissingBuvidAndTicket(t *testing.T) {
	fixedNow := time.Unix(1765353600, 0)
	var spiCalls atomic.Int32
	var ticketCalls atomic.Int32
	var receivedTicketCookie string
	var receivedHexSign string
	var receivedCSRF string
	var receivedTS string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/x/frontend/finger/spi":
			spiCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{
					"b_3": "BUVID3-OFFICIAL-TEST",
					"b_4": "BUVID4-OFFICIAL-TEST",
				},
			})
		case "/bapis/bilibili.api.ticket.v1.Ticket/GenWebTicket":
			if r.Method != http.MethodPost {
				t.Errorf("expected POST for GenWebTicket, got %s", r.Method)
			}
			ticketCalls.Add(1)
			receivedTicketCookie = r.Header.Get("Cookie")
			receivedHexSign = r.URL.Query().Get("hexsign")
			receivedCSRF = r.URL.Query().Get("csrf")
			receivedTS = r.URL.Query().Get("context[ts]")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{
					"ticket":     "TICKET-JWT-OFFICIAL",
					"created_at": fixedNow.Unix(),
					"ttl":        259200,
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := NewClient(server.Client())
	client.spiURL = server.URL + "/x/frontend/finger/spi"
	client.genTicketURL = server.URL + "/bapis/bilibili.api.ticket.v1.Ticket/GenWebTicket"
	client.nowFunc = func() time.Time { return fixedNow }

	bareCookie := "SESSDATA=sess_abc; bili_jct=csrf_xyz; DedeUserID=12345"
	enriched, changed := client.EnrichBrowserCookie(context.Background(), bareCookie)
	if !changed {
		t.Fatalf("expected changed=true")
	}
	if spiCalls.Load() != 1 || ticketCalls.Load() != 1 {
		t.Fatalf("expected 1 spi call and 1 ticket call, got spi=%d ticket=%d", spiCalls.Load(), ticketCalls.Load())
	}

	expectedTs := strconv.FormatInt(fixedNow.Unix(), 10)
	if receivedTS != expectedTs {
		t.Fatalf("expected ts=%s, got %s", expectedTs, receivedTS)
	}
	if receivedCSRF != "csrf_xyz" {
		t.Fatalf("expected csrf=csrf_xyz, got %s", receivedCSRF)
	}
	if receivedHexSign != computeBiliTicketHexSign(expectedTs) {
		t.Fatalf("unexpected hexsign: %s", receivedHexSign)
	}
	expectedTicketJar := parseOrderedCookies(receivedTicketCookie)
	if expectedTicketJar.Get("buvid3") != "BUVID3-OFFICIAL-TEST" {
		t.Fatalf("expected GenWebTicket call to carry newly fetched buvid3, got cookie=%s", receivedTicketCookie)
	}

	jar := parseOrderedCookies(enriched)
	if jar.Get("SESSDATA") != "sess_abc" || jar.Get("bili_jct") != "csrf_xyz" || jar.Get("DedeUserID") != "12345" {
		t.Fatalf("existing auth cookies altered: %s", enriched)
	}
	if jar.Get("buvid3") != "BUVID3-OFFICIAL-TEST" || jar.Get("buvid4") != "BUVID4-OFFICIAL-TEST" {
		t.Fatalf("missing enriched buvid3/4: %s", enriched)
	}
	if jar.Get("b_nut") != expectedTs {
		t.Fatalf("expected b_nut=%s, got %s", expectedTs, jar.Get("b_nut"))
	}
	if jar.Get("bili_ticket") != "TICKET-JWT-OFFICIAL" {
		t.Fatalf("expected bili_ticket=TICKET-JWT-OFFICIAL, got %s", jar.Get("bili_ticket"))
	}
	if jar.Get("bili_ticket_expires") != strconv.FormatInt(fixedNow.Unix()+259200, 10) {
		t.Fatalf("unexpected bili_ticket_expires: %s", jar.Get("bili_ticket_expires"))
	}
}

func TestEnrichBrowserCookiePreservesValidCookiesAndRefreshesExpiringTicket(t *testing.T) {
	fixedNow := time.Unix(1765353600, 0)
	var spiCalls atomic.Int32
	var ticketCalls atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/x/frontend/finger/spi":
			spiCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{"b_3": "SHOULD-NOT-OVERWRITE", "b_4": "SHOULD-NOT-OVERWRITE"},
			})
		case "/bapis/bilibili.api.ticket.v1.Ticket/GenWebTicket":
			ticketCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{
					"ticket":     "REFRESHED-TICKET",
					"created_at": fixedNow.Unix(),
					"ttl":        259200,
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := NewClient(server.Client())
	client.spiURL = server.URL + "/x/frontend/finger/spi"
	client.genTicketURL = server.URL + "/bapis/bilibili.api.ticket.v1.Ticket/GenWebTicket"
	client.nowFunc = func() time.Time { return fixedNow }

	// 1. Fresh cookie (> 6h remaining): zero network calls, zero overwrite.
	freshExpires := strconv.FormatInt(fixedNow.Add(24*time.Hour).Unix(), 10)
	fullCookie := "SESSDATA=s1; bili_jct=c1; buvid3=USER-B3; buvid4=USER-B4; b_nut=1700000000; bili_ticket=USER-TICKET; bili_ticket_expires=" + freshExpires
	out, changed := client.EnrichBrowserCookie(context.Background(), fullCookie)
	if changed || out != fullCookie {
		t.Fatalf("expected fresh full cookie untouched, changed=%v out=%s", changed, out)
	}
	if spiCalls.Load() != 0 || ticketCalls.Load() != 0 {
		t.Fatalf("expected 0 network calls for fresh cookie, got spi=%d ticket=%d", spiCalls.Load(), ticketCalls.Load())
	}

	// 2. Expiring JWT ticket (< 6h remaining, even without bili_ticket_expires): refreshes ONLY bili_ticket, keeps USER-B3/B4.
	claimsJSON, _ := json.Marshal(map[string]any{"exp": fixedNow.Add(2 * time.Hour).Unix()})
	expiringJWT := "eyJhbGciOiJIUzI1NiJ9." + base64.RawURLEncoding.EncodeToString(claimsJSON) + ".sig"
	expiringCookie := "SESSDATA=s1; bili_jct=c1; buvid3=USER-B3; buvid4=USER-B4; bili_ticket=" + expiringJWT
	out2, changed2 := client.EnrichBrowserCookie(context.Background(), expiringCookie)
	if !changed2 {
		t.Fatalf("expected expiring JWT ticket to be refreshed")
	}
	if spiCalls.Load() != 0 || ticketCalls.Load() != 1 {
		t.Fatalf("expected 0 spi calls and 1 ticket call, got spi=%d ticket=%d", spiCalls.Load(), ticketCalls.Load())
	}
	jar2 := parseOrderedCookies(out2)
	if jar2.Get("buvid3") != "USER-B3" || jar2.Get("buvid4") != "USER-B4" {
		t.Fatalf("existing buvid3/4 must never be overwritten: %s", out2)
	}
	if jar2.Get("bili_ticket") != "REFRESHED-TICKET" {
		t.Fatalf("expected REFRESHED-TICKET, got %s", jar2.Get("bili_ticket"))
	}
}

func TestEnrichBrowserCookieFailsOpenOnUpstreamErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client := NewClient(server.Client())
	client.spiURL = server.URL + "/x/frontend/finger/spi"
	client.genTicketURL = server.URL + "/bapis/bilibili.api.ticket.v1.Ticket/GenWebTicket"

	original := "SESSDATA=s1; bili_jct=c1"
	out, changed := client.EnrichBrowserCookie(context.Background(), original)
	if changed || out != original {
		t.Fatalf("expected fail-open with original cookie, got changed=%v out=%s", changed, out)
	}
}
