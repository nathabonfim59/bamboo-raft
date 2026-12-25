package guest

import (
	"strings"
	"testing"
)

// wipeTestLogin stands for a login in the files of these tests.
const wipeTestLogin = "planted-login-7731"

// TestWipeGitConfig: what goes, in every spelling git understands, and that all
// other bytes stay.
func TestWipeGitConfig(t *testing.T) {
	const at = wipeTestLogin + "@"
	for _, tt := range []struct{ name, in, want string }{
		{"empty", "", ""},
		{"nothing", "[user]\n\tname = U # c\n; x\n[alias]\n\tst = status\n", "[user]\n\tname = U # c\n; x\n[alias]\n\tst = status\n"},
		{"credential sections", "[user]\n\tname = U\n[credential]\n\thelper = store\n[Credential \"https://h\"]\n\tusername = u\n[alias]\n\tst = status\n",
			"[user]\n\tname = U\n[alias]\n\tst = status\n"},
		{"the last section", "[a]\n\tb = c\n  [credential]\n\thelper = store", "[a]\n\tb = c\n"},
		{"old subsection", "[credential.x]\nhelper = y\n[a]\n", "[a]\n"},
		{"two in a line", "[a] b = c\n[d][credential]\n\thelper = x\n[e]\n\tf = g\n", "[a] b = c\n[d][e]\n\tf = g\n"},
		{"variable in the header's line", "[credential] helper = x\n\tusername = u\n[a]\n", "[a]\n"},
		{"CR LF", "[credential]\r\n\thelper = x\r\n[a]\r\n\tb = c\r\n", "[a]\r\n\tb = c\r\n"},
		{"byte order mark", "\uFEFF[credential]\n\thelper = x\n[a]\n", "\uFEFF[a]\n"},
		{"a header in a value", "[a]\n\tb = \"\\\n[credential]\"\n\tc = d\n", "[a]\n\tb = \"\\\n[credential]\"\n\tc = d\n"},
		{"a header in a comment", "[a]\n# [credential]\n\tb = c\n", "[a]\n# [credential]\n\tb = c\n"},
		{"a similar name", "[credentials]\n\tb = c\n[credential-x]\n\tb = c\n", "[credentials]\n\tb = c\n[credential-x]\n\tb = c\n"},
		{"after a broken line", "[a]\n\t= x\n\tb == \"\n!\n[credential]\n\thelper = x\n[c]\n", "[a]\n\t= x\n\tb == \"\n!\n[c]\n"},
		{"a broken credential header", "[credential \"x]\n\thelper = x\n[c]\n", "[c]\n"},

		{"url sections", "[url \"https://u:" + at + "h/\"]\n\tinsteadOf = a\n[url \"https://" + at + "h/\"]\n\tinsteadOf = b\n" +
			"[url \"HTTP://" + at + "h\"]\n\tinsteadOf = c\n[url \"ssh://u:" + at + "h/\"]\n\tinsteadOf = d\n" +
			"[url \"ssh://git@h/\"]\n\tinsteadOf = e\n[url \"git@h:\"]\n\tinsteadOf = f\n[url \"https://h/a@b\"]\n\tinsteadOf = g\n",
			"[url \"ssh://git@h/\"]\n\tinsteadOf = e\n[url \"git@h:\"]\n\tinsteadOf = f\n[url \"https://h/a@b\"]\n\tinsteadOf = g\n"},
		{"broken url headers", "[url.https://" + at + "h/]\n\tinsteadOf = a\n[URL.HTTPS://u:" + at + "h/]\n\tinsteadOf = b\n" +
			"[url https://" + at + "h/]\n\tinsteadOf = c\n[url \"https:/\\/" + at + "h/\" x]\n\tinsteadOf = d\n[url.ssh://u:" + at + "h/\n\tinsteadOf = e\n" +
			"[url.https://h/a@b]\n\tinsteadOf = f\n[url.ssh://git@h/]\n\tinsteadOf = g\n",
			"[url.https://h/a@b]\n\tinsteadOf = f\n[url.ssh://git@h/]\n\tinsteadOf = g\n"},
		{"an escaped url", "[url\"https:/\\/" + at + "h/\"]\n\tinsteadOf = a\n[b]\n", "[b]\n"},

		{"extra headers", "[http]\n\textraHeader = Authorization: Basic " + wipeTestLogin + "\n\tsslVerify = true\n" +
			"[http \"https://h\"]\n\tEXTRAHEADER = \"authorization : Bearer " + wipeTestLogin + "\"\n\textraheader = X-Trace: 1\n",
			"[http]\n\tsslVerify = true\n[http \"https://h\"]\n\textraheader = X-Trace: 1\n"},
		{"a continued extra header", "[http]\n\textraheader = AUTHOR\\\nIZATION: \\\n" + wipeTestLogin + "\n\ta = b\n", "[http]\n\ta = b\n"},
		{"an extra header in the header's line", "[http] extraheader = Authorization: " + wipeTestLogin + "\n\ta = b\n", "[http] \n\ta = b\n"},
		{"an extra header elsewhere", "[a]\n\textraheader = Authorization: x\n", "[a]\n\textraheader = Authorization: x\n"},

		{"remotes", "[remote \"origin\"]\n\turl = https://" + at + "h/o/r.git ; mine\n\tpushURL=https://u:" + at + "h/o/r\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n",
			"[remote \"origin\"]\n\turl = https://h/o/r.git ; mine\n\tpushURL=https://h/o/r\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n"},
		{"submodules", "[submodule \"libs/a\"]\n\tactive = true\n\turl = https://" + at + "h/a\n", "[submodule \"libs/a\"]\n\tactive = true\n\turl = https://h/a\n"},
		{"a remote of another scheme", "[remote \"a\"]\n\turl = ssh://git:" + at + "h/r\n\turl = ssh://git@h/r\n\turl = git@h:r\n",
			"[remote \"a\"]\n\turl = ssh://git@h/r\n\turl = ssh://git@h/r\n\turl = git@h:r\n"},
		{"a remote with a helper", "[remote \"a\"]\n\turl = x::https://" + at + "h/r\n", "[remote \"a\"]\n\turl = x::https://h/r\n"},
		{"a quoted remote", "[remote \"a\"]\n\turl = https://\"" + wipeTestLogin + "\"\\\n@h/\"r s\"\n", "[remote \"a\"]\n\turl = https://\"\"\\\nh/\"r s\"\n"},
		{"a user with an at sign", "[remote \"a\"]\n\turl = https://a@b:" + at + "h/r\n", "[remote \"a\"]\n\turl = https://h/r\n"},
		{"a url elsewhere", "[a]\n\turl = https://u@h/\n", "[a]\n\turl = https://u@h/\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := wipeGitConfig([]byte(tt.in))
			if !ok || string(got) != tt.want {
				t.Fatalf("wipeGitConfig = %q, %v\nwant %q", got, ok, tt.want)
			}
			if again, _ := wipeGitConfig(got); string(again) != tt.want {
				t.Errorf("a second time: %q", again)
			}
		})
	}
}

// FuzzWipeGitConfig: any bytes end without a panic and never grow.
func FuzzWipeGitConfig(f *testing.F) {
	for _, s := range []string{"[credential]\nhelper = x\n[a \"b\\", "[remote \"a\"]\nurl = \"https://x@h\\", "[http]\nextraheader = Authorization: \\\r\n x", "[", "a", "a=\\"} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		once, ok := wipeGitConfig(data)
		if !ok || len(once) > len(data) {
			t.Fatalf("%d bytes became %d, %v", len(data), len(once), ok)
		}
	})
}

func TestWipeNpmrc(t *testing.T) {
	const x = wipeTestLogin
	in := "registry=https://r/\n//r/:_authToken=" + x + "\n_auth = " + x + "\r\n  //r/:_password=" + x + "\n\"//q/:_authToken\"=" + x +
		"\nalways-auth=true\n; _auth is gone\n_authToken\nmy_auth=1\n//r/:username=u\n_password=" + x + "\r_auth=" + x
	want := "registry=https://r/\nalways-auth=true\n; _auth is gone\n_authToken\nmy_auth=1\n//r/:username=u\n"
	if got, ok := wipeNpmrc([]byte(in)); !ok || string(got) != want {
		t.Errorf("wipeNpmrc = %q, %v\nwant %q", got, ok, want)
	}
}

// TestWipeDockerConfig: only the value of auths changes; what is not one JSON
// object goes whole.
func TestWipeDockerConfig(t *testing.T) {
	const entry = `{"r.example": {"auth": "` + wipeTestLogin + `"}}`
	for _, tt := range []struct {
		name, in, want string
		ok             bool
	}{
		{"auths", "{\n\t\"credsStore\": \"desktop\",\n\t\"auths\": " + entry + ",\n\t\"n\": 1.0\n}\n", "{\n\t\"credsStore\": \"desktop\",\n\t\"auths\": {},\n\t\"n\": 1.0\n}\n", true},
		{"another case", `{"Auths":` + entry + `,"AUTHS":` + entry + `}`, `{"Auths":{},"AUTHS":{}}`, true},
		{"an escaped name", `{"\u0061uths":` + entry + `}`, `{"\u0061uths":{}}`, true},
		{"not an object", `{"auths":["` + wipeTestLogin + `"]}`, `{"auths":{}}`, true},
		{"empty already", `{"auths": { }}`, `{"auths": { }}`, true},
		{"none", `{"a":{"auths":1}}`, `{"a":{"auths":1}}`, true},
		{"an array", `[]`, "", false},
		{"cut off", `{"auths":` + entry, "", false},
		{"two values", `{} {}`, "", false},
		{"a comment", "{} // " + wipeTestLogin, "", false},
		{"empty file", "", "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := wipeDockerConfig([]byte(tt.in))
			if ok != tt.ok || string(got) != tt.want {
				t.Errorf("wipeDockerConfig = %q, %v; want %q, %v", got, ok, tt.want, tt.ok)
			}
			if strings.Contains(string(got), wipeTestLogin) {
				t.Error("the login is still there")
			}
		})
	}
}

// TestWipeClaudeConfig: only the saved key and the account go, wherever they
// stand, and every other byte stays; what is not one JSON object goes whole.
func TestWipeClaudeConfig(t *testing.T) {
	const (
		key     = `"primaryApiKey": "` + wipeTestLogin + `"`
		account = `"oauthAccount": {"accountUuid": "` + wipeTestLogin + `", "x": [1, {}]}`
	)
	for _, tt := range []struct {
		name, in, want string
		ok             bool
	}{
		{"both among others", "{\n  \"a\": 1.0,\n  " + key + ",\n  \"b\": {\"c\": [ ]},\n  " + account + ",\n  \"d\": \"e\"\n}\n",
			"{\n  \"a\": 1.0,\n  \"b\": {\"c\": [ ]},\n  \"d\": \"e\"\n}\n", true},
		{"first", "{\n  " + key + ",\n  \"a\": 1\n}", "{\n  \"a\": 1\n}", true},
		{"both first", "{" + key + " , " + account + " , \"a\": 1, \"b\": 2}", "{  \"a\": 1, \"b\": 2}", true},
		{"last", `{"a": 1, ` + key + `}`, `{"a": 1}`, true},
		{"first and last", `{` + key + `, "a": 1, ` + account + `}`, `{ "a": 1}`, true},
		{"nothing else", `{` + key + `,` + account + `}`, `{}`, true},
		{"an escaped name", `{"\u0070rimaryApiKey": "` + wipeTestLogin + `", "a": 1}`, `{ "a": 1}`, true},
		{"a repeated name", `{` + key + `, "a": 1, "a": 2, ` + key + `}`, `{ "a": 1, "a": 2}`, true},
		{"deeper down", `{"p": {"primaryApiKey": 1}, "q": ["oauthAccount"]}`, `{"p": {"primaryApiKey": 1}, "q": ["oauthAccount"]}`, true},
		{"another case", `{"primaryapikey": 1}`, `{"primaryapikey": 1}`, true},
		{"half a surrogate pair", `{"a": "x\ud83d", ` + key + `}`, `{"a": "x\ud83d"}`, true},
		{"empty", `{ }`, `{ }`, true},
		{"an array", `["` + wipeTestLogin + `"]`, "", false},
		{"cut off", `{` + key, "", false},
		{"two values", `{} {` + key + `}`, "", false},
		{"empty file", "", "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := wipeClaudeConfig([]byte(tt.in))
			if ok != tt.ok || string(got) != tt.want {
				t.Errorf("wipeClaudeConfig = %q, %v; want %q, %v", got, ok, tt.want, tt.ok)
			}
			if strings.Contains(string(got), wipeTestLogin) {
				t.Error("the login is still there")
			}
		})
	}
}
