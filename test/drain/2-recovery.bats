#!/usr/bin/env bats

load drain

start_replica_drain() {
  eos fs config "$1" configstatus=drain
}

location_count() {
  [ "$(replicas "$1" | wc -l)" -eq "$2" ]
}

verified_locations() {
  local verified
  verified=$(eos file check "$1" | awk '
    { for (i = 1; i <= NF; ++i) {
        if ($i ~ /^diskchecksum=/) {
          sub(/^diskchecksum=/, "", $i)
          gsub(/"/, "", $i)
          if ($i ~ /^[0-9a-fA-F]+$/ && $i !~ /^0+$/) { ++n }
        }
      }
    }
    END { print n + 0 }')
  [ "$verified" -ge "$2" ]
}

@test "drain recovery retires a location only when two verified replicas remain" {
  local fsid group selected source peer extra file
  local -A writable
  while read -r fsid; do
    [ "$(fs_value "$fsid" configstatus)" = rw ] || continue
    [ "$(fs_value "$fsid" local.drain)" = nodrain ] || continue
    group=$(fs_value "$fsid" schedgroup)
    [[ $group = default.* ]] || continue
    writable[$group]=$(( ${writable[$group]:-0} + 1 ))
    if [ "${writable[$group]}" -ge 3 ] && empty_group "$group"; then
      selected=$group
      break
    fi
  done < <(fs_ids)
  [ -n "${selected-}" ] || skip "need three writable filesystems in a default scheduling group"
  make_file "$logs/replicated" 32K
  eos mkdir "$testdir/recovery"
  eos attr set default=replica "$testdir/recovery"
  eos attr set sys.forced.nstripes=2 "$testdir/recovery"
  eos attr set "sys.forced.group=${selected##*.}" "$testdir/recovery"
  file="$testdir/recovery/file"
  upload "$logs/replicated" "$file"
  wait_until 15 location_count "$file" 2
  source=$(replicas "$file" | head -1)
  peer=$(replicas "$file" | tail -1)

  # Placement has no spare destinations. First check that recovery will not
  # drop the source when it cannot produce a second verified copy.
  while read -r fsid; do
    [ "$(fs_value "$fsid" schedgroup)" = "$selected" ] || continue
    [ "$fsid" != "$source" ] && [ "$fsid" != "$peer" ] || continue
    [ "$(fs_value "$fsid" configstatus)" = rw ] || continue
    fs_set "$fsid" configstatus ro
    extra=$fsid
  done < <(fs_ids)
  [ -n "${extra-}" ]
  undo eos fs config "$source" configstatus=rw
  space_set default drainer.retries 0
  space_set default drainer.repair.replica on
  eos fs config "$source" configstatus=drain
  wait_until 140 drain_state "$source" failed
  [ "$(replicas "$file" | sort -n)" = "$(printf '%s\n%s\n' "$source" "$peer" | sort -n)" ]
  same_file "$logs/replicated" "$file"

  # With an existing third replica and no eligible spare, the verified
  # survivors allow recovery to finish the drain without copying again.
  eos fs config "$extra" configstatus=rw
  eos file replicate "$file" "$peer" "$extra"
  wait_until 30 location_count "$file" 3
  eos file verify "$file" "$peer" -checksum
  eos file verify "$file" "$extra" -checksum
  wait_until 30 verified_locations "$file" 2
  eos fs config "$extra" configstatus=ro
  wait_until 20 start_replica_drain "$source"
  wait_until 140 drain_state "$source" drained
  [ "$(replicas "$file" | sort -n)" = "$(printf '%s\n%s\n' "$peer" "$extra" | sort -n)" ]
  same_file "$logs/replicated" "$file"
}
