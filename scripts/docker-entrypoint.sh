#!/usr/bin/env bash
# Container entrypoint: run the given command as the host user (HOST_UID:HOST_GID).
# Files written to the bind mount then belong to you, not to root. Java/Hadoop also need a
# passwd entry for the effective user, which a plain `user:` mapping in compose does not give.
set -euo pipefail

uid="${HOST_UID:-1000}"
gid="${HOST_GID:-1000}"

if [[ "$uid" != "0" ]]; then
  getent group "$gid" > /dev/null || groupadd -g "$gid" dq
  getent passwd "$uid" > /dev/null || useradd -u "$uid" -g "$gid" -d /tmp -M -s /bin/bash dq
  exec setpriv --reuid="$uid" --regid="$gid" --clear-groups "$@"
fi
exec "$@"
