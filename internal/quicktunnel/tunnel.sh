# Quick tunnels in the guest, as its user (quicktunnel.go). The last line of the
# output is the answer. Exit 94: no cloudflared; 95: no tunnel; others: broken.
set -u
umask 077
dir=$HOME/.cache/bbraft/tunnels
mkdir -p -- "$dir" || exit 90
exec 9>"$dir/lock" || exit 90
flock -w 30 9 || exit 91

# The tunnels to a port, of any release.
pids() {
	pgrep -f -- "$dir/cloudflared-[^ ]* .*--url http://localhost:$1( |\$)"
}

stop() {
	local sig try
	for sig in TERM KILL; do
		pids "$1" >/dev/null || break
		pids "$1" | xargs -r kill -"$sig" 2>/dev/null
		for try in {1..25}; do
			pids "$1" >/dev/null || break
			sleep 0.2
		done
	done
	! pids "$1" >/dev/null || return 1
	rm -rf -- "${dir:?}/${1:?}"
}

# The address is kept beside the log, which loses it when it is rotated.
ready() {
	[ -s "$own/address" ] && return
	grep -q 'Registered tunnel connection' "$own/cloudflared.log" 2>/dev/null || return
	grep -oE 'https://[a-z0-9-]+\.trycloudflare\.com' "$own/cloudflared.log" |
		grep -v '//api\.' | head -n 1 >"$own/address"
	[ -s "$own/address" ]
}

pinned() {
	[ "$(sha256sum 2>/dev/null <"$1" | cut -d' ' -f1)" = "$BBRAFT_TUNNEL_SHA256" ]
}

start() {
	local port=$1 bin=$dir/cloudflared-$BBRAFT_TUNNEL_VERSION tmp
	own=$dir/$port
	if pids "$port" >/dev/null && ready; then
		cat -- "$own/address"
		return 0
	fi
	stop "$port" || return 92
	if ! [ -f "$bin" ] || ! pinned "$bin"; then
		tmp=$(mktemp "$dir/download.XXXXXX") || return 90
		if ! curl -fsSL --max-time 50 -o "$tmp" "$BBRAFT_TUNNEL_URL" || ! pinned "$tmp"; then
			rm -f -- "$tmp"
			return 94
		fi
		chmod 700 "$tmp" && mv -f -- "$tmp" "$bin" || return 90
	fi
	mkdir -p -- "$own" || return 90
	# Visitors can make cloudflared log without end. In a --log-directory it rotates
	# its log: 1 MB, and five old ones. Its stderr says the same and is dropped.
	#
	# An empty config: with one of the user's own, cloudflared would not do what
	# --url says. A clean environment, because it reads TUNNEL_* from it.
	env -i HOME="$HOME" PATH="$PATH" setsid "$bin" --config /dev/null tunnel --no-autoupdate \
		--log-directory "$own" --url "http://localhost:$port" </dev/null >/dev/null 2>&1 9>&- &
	for try in {1..150}; do
		sleep 0.2
		if ready; then
			cat -- "$own/address"
			return 0
		fi
		kill -0 $! 2>/dev/null || break
	done
	stop "$port"
	return 95
}

for port in $BBRAFT_TUNNEL_PORTS; do
	case $BBRAFT_TUNNEL_ACTION in
	start) start "$port" || exit ;;
	stop) stop "$port" || exit 92 ;;
	list) ! pids "$port" >/dev/null || running="${running-} $port" ;;
	*) exit 90 ;;
	esac
done
if [ "$BBRAFT_TUNNEL_ACTION" = list ]; then
	echo "${running-}"
fi
