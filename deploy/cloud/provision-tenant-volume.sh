#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
umask 077
tenant=${1:-}
mode=${2:-xfs}
[[ $tenant =~ ^[a-z0-9][a-z0-9_-]{2,47}$ ]] || { echo 'Invalid tenant ID' >&2; exit 2; }
[[ $mode == xfs || $mode == loop ]] || exit 2
[[ $EUID == 0 ]] || { echo 'Host provisioning needs root' >&2; exit 1; }
owner=velo-gw
uid=$(id -u "$owner")
gid=$(id -g "$owner")
(( uid != 0 && gid != 0 )) || exit 1
root=/var/lib/velo-tenants
runtime=/run/velo-tenants
data="$root/$tenant"
run="$runtime/$tenant"
install -d -m 0711 -o root -g root "$root" "$runtime"
exec 9>"$root/.provision.lock"
flock -x 9
[[ ! -L $data && ! -L $run ]] || exit 1
mkdir -p -m 0700 "$data" "$run"
if [[ $mode == xfs ]]; then
    project=${3:-}
    [[ $project =~ ^[1-9][0-9]{0,8}$ ]] || { echo 'Supply a reserved XFS project ID' >&2; exit 2; }
    [[ $(findmnt -n -o FSTYPE --target "$data") == xfs ]] || exit 1
    findmnt -n -o OPTIONS --target "$data" | grep -Eq '(^|,)(pquota|prjquota)(,|$)'
    mountpoint=$(findmnt -n -o TARGET --target "$data")
    xfs_quota -x -c "project -s -p $data $project" "$mountpoint"
    xfs_quota -x -c "limit -p bhard=2g $project" "$mountpoint"
    xfs_quota -x -c "project -c -p $data $project" "$mountpoint"
else
    images=/var/lib/velo-tenant-images
    install -d -m 0700 -o root -g root "$images"
    image="$images/$tenant.img"
    [[ ! -L $image ]] || exit 1
    if [[ ! -e $image ]]; then
        truncate -s 2G "$image"
        mkfs.ext4 -q "$image"
    fi
    [[ -f $image && $(stat -c %s "$image") == 2147483648 ]] || exit 1
    if ! mountpoint -q "$data"; then
        [[ -z $(find "$data" -mindepth 1 -print -quit) ]] || exit 1
        mount -o loop,nodev,nosuid,noexec "$image" "$data"
    fi
    losetup -j "$image" --noheadings --output NAME | grep -Fx "$(findmnt -n -o SOURCE --target "$data")"
fi
chown "$uid:$gid" "$data" "$run"
chmod 0700 "$data" "$run"
