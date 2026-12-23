package computeruse

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net/url"
	"time"
)

const (
	// maxSelector and maxURL bound what the browser tools take.
	maxSelector = 4 << 10
	maxURL      = 8 << 10
	// browserTimeout bounds one browser tool; navigate waits for the load
	// within it.
	browserTimeout = 45 * time.Second
	loadTimeout    = 30 * time.Second
	// maxPageText is how much of the page's text get_browser_state returns,
	// in characters.
	maxPageText = 20000
)

// checkNavURL accepts http and https URLs with a host, and about:blank.
func checkNavURL(raw string) error {
	if err := checkText("url", raw, maxURL); err != nil {
		return err
	}
	if raw == "about:blank" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return badArg("url must be an http or https URL, or about:blank")
	}
	return nil
}

// withPage runs f on Chromium's current page.
func (s *Server) withPage(ctx context.Context, f func(*cdpSession) ([]content, error)) ([]content, error) {
	ctx, cancel := context.WithTimeout(ctx, browserTimeout)
	defer cancel()
	page, err := s.openPage(ctx)
	if err != nil {
		return nil, err
	}
	defer page.Close()
	return f(page)
}

// pageInfo is where the page is.
type pageInfo struct {
	URL        string `json:"url"`
	Title      string `json:"title"`
	ReadyState string `json:"ready_state"`
}

const pageInfoJS = `({url: location.href, title: document.title, ready_state: document.readyState})`

func toolBrowserNavigate(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		URL *string `json:"url"`
	}](args)
	if err != nil {
		return nil, err
	}
	if a.URL == nil {
		return nil, badArg("url is required")
	}
	if err := checkNavURL(*a.URL); err != nil {
		return nil, err
	}
	return s.withPage(ctx, func(p *cdpSession) ([]content, error) {
		res, err := p.call(ctx, "Page.navigate", map[string]any{"url": *a.URL})
		if err != nil {
			return nil, err
		}
		var nav struct {
			ErrorText string `json:"errorText"`
		}
		_ = json.Unmarshal(res, &nav)
		if nav.ErrorText != "" {
			return nil, &toolError{"navigation failed: " + truncate(nav.ErrorText, 200)}
		}
		_, _ = p.call(ctx, "Page.bringToFront", map[string]any{})
		info, err := waitLoad(ctx, p)
		if err != nil {
			return nil, err
		}
		return textJSON(info), nil
	})
}

// waitLoad polls the page until its document is complete, bounded by
// loadTimeout; a page still loading then is reported as it is. Errors
// while the page changes (its context goes away) are retried.
func waitLoad(ctx context.Context, p *cdpSession) (pageInfo, error) {
	lctx, cancel := context.WithTimeout(ctx, loadTimeout)
	defer cancel()
	var info pageInfo
	for {
		var cur pageInfo
		if err := p.eval(lctx, pageInfoJS, &cur); err == nil {
			info = cur
			if cur.ReadyState == "complete" {
				return info, nil
			}
		}
		select {
		case <-lctx.Done():
			if ctx.Err() != nil {
				return info, ctx.Err()
			}
			if info.ReadyState == "" {
				return info, &toolError{"the page did not answer in time"}
			}
			return info, nil
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// checkSelector checks a CSS selector's size and text; the page itself
// judges its syntax.
func checkSelector(sel *string) error {
	if sel == nil || *sel == "" {
		return badArg("selector is required")
	}
	return checkText("selector", *sel, maxSelector)
}

func toolBrowserClick(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		Selector *string `json:"selector"`
	}](args)
	if err != nil {
		return nil, err
	}
	if err := checkSelector(a.Selector); err != nil {
		return nil, err
	}
	return s.withPage(ctx, func(p *cdpSession) ([]content, error) {
		// The selector is a JSON string literal: data, never code.
		js := `(function (sel) {
  const el = document.querySelector(sel);
  if (!el) return {ok: false};
  el.scrollIntoView({block: "center", inline: "center"});
  el.click();
  return {ok: true, tag: el.tagName.toLowerCase(), text: Array.from((el.innerText || el.value || "").toString()).slice(0, 200).join("")};
})(` + jsString(*a.Selector) + `)`
		var r struct {
			OK   bool   `json:"ok"`
			Tag  string `json:"tag"`
			Text string `json:"text"`
		}
		if err := p.eval(ctx, js, &r); err != nil {
			return nil, err
		}
		if !r.OK {
			return nil, &toolError{"no element matches the selector"}
		}
		return textJSON(map[string]string{"clicked": r.Tag, "text": r.Text}), nil
	})
}

func toolBrowserType(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		Selector *string `json:"selector"`
		Text     *string `json:"text"`
		Clear    bool    `json:"clear"`
		Submit   bool    `json:"submit"`
	}](args)
	if err != nil {
		return nil, err
	}
	if err := checkSelector(a.Selector); err != nil {
		return nil, err
	}
	if a.Text == nil {
		return nil, badArg("text is required")
	}
	if err := checkText("text", *a.Text, maxTypeText); err != nil {
		return nil, err
	}
	return s.withPage(ctx, func(p *cdpSession) ([]content, error) {
		empty := "false"
		if a.Clear {
			empty = "true"
		}
		js := `(function (sel, clear) {
  const el = document.querySelector(sel);
  if (!el) return false;
  el.scrollIntoView({block: "center", inline: "center"});
  el.focus();
  if (clear) {
    if ("value" in el) { el.value = ""; el.dispatchEvent(new Event("input", {bubbles: true})); }
    else if (el.isContentEditable) { el.textContent = ""; }
  }
  return true;
})(` + jsString(*a.Selector) + `, ` + empty + `)`
		var found bool
		if err := p.eval(ctx, js, &found); err != nil {
			return nil, err
		}
		if !found {
			return nil, &toolError{"no element matches the selector"}
		}
		if *a.Text != "" {
			if _, err := p.call(ctx, "Input.insertText", map[string]any{"text": *a.Text}); err != nil {
				return nil, err
			}
		}
		if a.Submit {
			for _, typ := range []string{"keyDown", "keyUp"} {
				ev := map[string]any{"type": typ, "key": "Enter", "code": "Enter", "windowsVirtualKeyCode": 13, "nativeVirtualKeyCode": 13}
				if typ == "keyDown" {
					ev["text"] = "\r"
				}
				if _, err := p.call(ctx, "Input.dispatchKeyEvent", ev); err != nil {
					return nil, err
				}
			}
		}
		return done(nil)
	})
}

func toolBrowserState(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	if _, err := decodeArgs[struct{}](args); err != nil {
		return nil, err
	}
	pages, err := s.pages(ctx)
	if err != nil {
		return nil, err
	}
	return s.withPage(ctx, func(p *cdpSession) ([]content, error) {
		js := fmt.Sprintf(`({url: location.href, title: document.title, ready_state: document.readyState,
  text: Array.from(document.body ? document.body.innerText : "").slice(0, %d).join("")})`, maxPageText)
		var st struct {
			URL        string `json:"url"`
			Title      string `json:"title"`
			ReadyState string `json:"ready_state"`
			Text       string `json:"text"`
		}
		if err := p.eval(ctx, js, &st); err != nil {
			return nil, err
		}
		type tab struct {
			ID    string `json:"id"`
			Title string `json:"title"`
			URL   string `json:"url"`
		}
		tabs := make([]tab, 0, len(pages))
		for _, t := range pages {
			tabs = append(tabs, tab{t.ID, t.Title, t.URL})
		}
		return textJSON(map[string]any{
			"url": st.URL, "title": st.Title, "ready_state": st.ReadyState, "text": st.Text, "tabs": tabs,
		}), nil
	})
}
