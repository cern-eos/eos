#!/usr/bin/env bats

load drain

start_drain_again() {
  eos fs config "$1" configstatus=drain
}

@test "terminal drain outcome reports namespace entries and no eligible destinations" {
  local fsid group selected source destination file
  local -A writable
  while read -r fsid; do
    [ "$(fs_value "$fsid" configstatus)" = rw ] || continue
    [ "$(fs_value "$fsid" local.drain)" = nodrain ] || continue
    group=$(fs_value "$fsid" schedgroup)
    [[ $group = default.* ]] || continue
    writable[$group]=$(( ${writable[$group]:-0} + 1 ))
    if [ "${writable[$group]}" -ge 2 ] && empty_group "$group"; then
      selected=$group
      break
    fi
  done < <(fs_ids)
  [ -n "${selected-}" ] || skip "need an empty default scheduling group with two writable filesystems"
  make_file "$logs/outcome" 16K
  eos attr set default=replica "$testdir"
  eos attr set sys.forced.nstripes=1 "$testdir"
  eos attr set "sys.forced.group=${selected##*.}" "$testdir"
  file="$testdir/outcome"
  upload "$logs/outcome" "$file"
  source=$(replicas "$file" | head -1)
  [ "$(fs_value "$source" schedgroup)" = "$selected" ]

  while read -r fsid; do
    [ "$fsid" != "$source" ] || continue
    [ "$(fs_value "$fsid" schedgroup)" = "$selected" ] || continue
    [ "$(fs_value "$fsid" configstatus)" = rw ] || continue
    fs_set "$fsid" configstatus ro
    destination=$fsid
  done < <(fs_ids)
  [ -n "${destination-}" ]
  undo eos fs config "$source" configstatus=rw
  space_set default drainer.retries 1
  space_set default drainer.repair.replica off

  eos fs config "$source" configstatus=drain
  wait_until 140 drain_state "$source" failed
  [ "$(eos fs dumpmd "$source" --count)" = "num_files=1" ]
  [ "$(fs_value "$source" local.drain.remaining)" = 1 ]
  [ "$(fs_value "$source" local.drain.attempts)" = 2 ]
  [ "$(fs_value "$source" local.drain.failure_reasons)" = "no_destination:2" ]

  # The outcome is stored outside the worker, which is retired every 5 s.
  sleep 6
  [ "$(fs_value "$source" local.drain.remaining)" = 1 ]
  [ "$(fs_value "$source" local.drain.failure_reasons)" = "no_destination:2" ]

  eos fs config "$destination" configstatus=rw
  wait_until 20 start_drain_again "$source"
  wait_until 140 drain_state "$source" drained
  [ "$(eos fs dumpmd "$source" --count)" = "num_files=0" ]
  [ "$(fs_value "$source" local.drain.remaining)" = 0 ]
  [ -z "$(fs_value "$source" local.drain.failure_reasons)" ]
  same_file "$logs/outcome" "$file"
}
