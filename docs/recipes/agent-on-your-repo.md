# Recipe: an agent on your repository

This walkthrough gives an agent harness running in a sandbox your repository
and an AI key, asks it to change the code, and then switches the key while the
sandbox runs. It takes about ten minutes. You need the `bbraft` CLI signed in
([Get started](../get-started.md)), a git credential for your repository's host
and an API key of an AI provider. The examples use OpenAI's key and the pi
harness; any key of the [table](../ai-credentials.md#what-a-sandbox-gets) works
the same way.

The key never goes through the CLI's arguments, never into the sandbox's disk
and never into a snapshot: the server keeps it encrypted in a **credential
profile** and the sandbox gets it as an environment variable, in memory.

## 1. A credential profile with your key

A profile is a named set of AI keys. Every account has a `default` one; create
one for this project so that its key does not reach your other sandboxes. The
key is read from standard input or a file, never from an argument, so it stays
out of your shell history and the process list:

```sh
bbraft ai profile new my-project
bbraft ai profile set-key my-project openai-api-key --value-file openai.key
bbraft ai profiles
```

The list shows `openai-api-key` with the last four characters of the key. The
key itself is never shown again, by the CLI or the API.

## 2. An environment with your repository and the profile

An [environment](../environments.md) is what a sandbox starts with: here, your
repository, cloned into the sandbox's home directory, and the profile's keys.

```sh
bbraft git credential add github.com --token-file gh-token.txt
bbraft env create my-project
bbraft env repo add my-project acme/web --branch main
bbraft env flags my-project --pass-github=true --pass-agents-credentials=true
```

Then name the profile in the environment (`credentialProfileId` takes the
profile's id or name; `null` means the account's default). The CLI has no flag
for it yet, so this step uses the HTTP API, with `BBRAFT_API_URL` and
`BBRAFT_API_KEY` set as for the CLI; the path takes the environment's id:

```sh
env_id=$(curl -fsS "$BBRAFT_API_URL/api/v1/environments" -H "Authorization: Bearer $BBRAFT_API_KEY" |
  jq -r '.environments[] | select(.name == "my-project") | .id')
curl -fsS -X PUT "$BBRAFT_API_URL/api/v1/environments/$env_id" \
  -H "Authorization: Bearer $BBRAFT_API_KEY" -H 'Content-Type: application/json' \
  -d '{"credentialProfileId":"my-project"}'
```

`passAgentsCredentials` is on by default. An environment that is
`safeForThirdParties` gets no AI key at all, so leave that off for this one.

Your own variables win over the profile's: if the environment sets
`OPENAI_API_KEY` itself, the sandbox gets that one. A variable such as
`OPENAI_BASE_URL` in the environment points the harness at another endpoint
(a gateway of your company, for example) and still uses the profile's key.

## 3. A sandbox and a prompt

```sh
id=$(bbraft new --environment my-project --json | jq -r 'select(.event == "ready") | .id')
bbraft prompt "$id" --provider pi --new "Add a short Development section to README.md"
```

The sandbox clones `acme/web` into `/home/user/web` when it starts. The first
prompt for a harness installs it, so it takes a minute longer. The CLI follows
the turn and prints the reply and the tool calls; then look at the change:

```sh
bbraft exec "$id" -- git -C /home/user/web diff
```

The change is in the sandbox's copy of the repository, not pushed anywhere:
commit and push it from the sandbox (`bbraft ssh "$id"`) when you are happy
with it.

## 4. Switch the key while the sandbox runs

Add a second key as another account of the same credential (it waits, unused),
then switch to it:

```sh
bbraft ai add-account openai-api-key --profile my-project --value-file openai-2.key
bbraft ai accounts openai-api-key --profile my-project    # numbered, the one in use marked
bbraft ai switch openai-api-key 2 --profile my-project
```

The running sandbox gets the new key within seconds, without a restart, and
the next prompt uses it. A stopped sandbox gets it when it starts. The same
happens when you set or delete a key, or change the profile in other ways
([When a change reaches a sandbox](../ai-credentials.md#when-a-change-reaches-a-sandbox)).

## When a harness has no key

A prompt for a harness that has no key in the sandbox and is not signed in
there is accepted, and its run fails before the harness starts:

```text
prompt failed: Prompting is locked until Kimi Code is configured: add its API
key to the sandbox's credential profile (bbraft ai profile set-key), pass one in
the sandbox's environment, or sign in inside the sandbox.
```

Add the harness's key to the profile with `bbraft ai profile set-key` (it
reaches the running sandbox at once),
or sign in inside the sandbox with the harness's own login. See
[Prompting without a credential](../ai-credentials.md#prompting-without-a-credential).
