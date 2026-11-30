package internet

import (
	"strings"
	"testing"
)

func TestExtractMisnestedEndTagKeepsHiddenState(t *testing.T) {
	for _, body := range []string{
		`<body><span><div hidden></span>secret</div><p>Visible</p></body>`,
		`<body><span><em hidden></span>secret</em><p>Visible</p></body>`,
		`<body><a><div aria-hidden="true"></a>secret</div><p>Visible</p></body>`,
		`<body><div><span style="display:none"></div>secret</span><p>Visible</p></body>`,
		`<body><section><nav></section>secret</nav><p>Visible</p></body>`,
		`<body><div hidden></span></article>secret</div><p>Visible</p></body>`,
		`<body><div hidden><table><td></div>secret</td></table></div><p>Visible</p></body>`,
		`<body><span><script></span>secret()</script><style></span>secret{}</style><p>Visible</p></body>`,
	} {
		doc, e := extractHTML(strings.NewReader(body))
		if e != nil || strings.Contains(doc.Text, "secret") || !strings.Contains(doc.Text, "Visible") {
			t.Fatalf("hidden content revealed by end tag: %q %q %v", body, doc.Text, e)
		}
	}
}

func TestExtractEndTagClosesMatchingElement(t *testing.T) {
	cases := map[string]string{
		`<body><div><p hidden>secret</div>shown</body>`:                 "shown",
		`<body><ul><li hidden>secret</ul>shown</body>`:                  "shown",
		`<body><div hidden>secret</div>shown</body>`:                    "shown",
		`<body><span hidden><b>secret</span>shown</body>`:               "shown",
		`<body><main><p>lead</span>kept</main>outside</body>`:           "lead\nkept",
		`<body><main><div><b>bold</div>tail</main>outside</body>`:       "bold\ntail",
		`<body><b><div>inner</b>still</div><p hidden>secret</p></body>`: "inner\nstill",
	}
	for body, want := range cases {
		doc, e := extractHTML(strings.NewReader(body))
		if e != nil || doc.Text != want {
			t.Fatalf("%q: got %q want %q (%v)", body, doc.Text, want, e)
		}
	}
}

func TestExtractEndTagScopeRules(t *testing.T) {
	stack := func(names ...string) *extraction {
		s := &extraction{}
		for _, name := range names {
			s.stack = append(s.stack, element{name: name})
		}
		return s
	}
	cases := []struct {
		stack []string
		tag   string
		want  int
	}{
		{[]string{"div", "span"}, "span", 1},
		{[]string{"span", "div"}, "span", -1},
		{[]string{"span", "em"}, "span", 0},
		{[]string{"div", "table", "td"}, "div", -1},
		{[]string{"div", "p", "span"}, "div", 0},
		{[]string{"li", "ol"}, "li", -1},
		{[]string{"li", "ul"}, "li", -1},
		{[]string{"li", "div"}, "li", 0},
		{[]string{"p", "button"}, "p", -1},
		{[]string{"p", "span"}, "p", 0},
		{[]string{"div"}, "article", -1},
		{nil, "div", -1},
	}
	for _, test := range cases {
		if got := stack(test.stack...).match(test.tag); got != test.want {
			t.Fatalf("%v </%s>: got %d want %d", test.stack, test.tag, got, test.want)
		}
	}
}
