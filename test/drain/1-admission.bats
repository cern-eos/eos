#!/usr/bin/env bats

load ../bats/eos

drain_state() {
  [ "$(fs_value "$1" local.drain)" = "$2" ]
}

drain_started() {
  case "$(fs_value "$1" local.drain)" in
    prepare|draining|stalling|drained) return 0 ;;
    *) return 1 ;;
  esac
}

@test "filesystem drain queues by scheduling group without fencing a waiting destination" {
  local fsid group selected other same second old_group old_node
  local -A first_in_group
  while read -r fsid; do
    [ "$(fs_value "$fsid" configstatus)" = rw ] || continue
    [ "$(fs_value "$fsid" local.drain)" = nodrain ] || continue
    group=$(fs_value "$fsid" schedgroup)
    [[ $group = default.* ]] || continue
    if [ -z "${first_in_group[$group]-}" ]; then
      first_in_group[$group]=$fsid
    else
      selected=$group
    fi
  done < <(fs_ids)
  [ -n "${selected-}" ] || skip "need two writable filesystems in one default scheduling group"
  for group in "${!first_in_group[@]}"; do
    if [ "$group" != "$selected" ]; then
      other=$group
      break
    fi
  done
  [ -n "${other-}" ] || skip "need a second default scheduling group"

  make_file "$logs/input" 4K
  for group in "$selected" "$other"; do
    eos mkdir "$testdir/$group"
    eos attr set default=replica "$testdir/$group"
    eos attr set sys.forced.nstripes=1 "$testdir/$group"
    eos attr set "sys.forced.group=${group##*.}" "$testdir/$group"
    upload "$logs/input" "$testdir/$group/file"
  done
  same=$(replicas "$testdir/$selected/file" | head -1)
  other=$(replicas "$testdir/$other/file" | head -1)
  [ "$(fs_value "$same" schedgroup)" = "$selected" ]
  [ -n "$other" ]
  while read -r fsid; do
    [ "$fsid" != "$same" ] || continue
    [ "$(fs_value "$fsid" schedgroup)" = "$selected" ] || continue
    [ "$(fs_value "$fsid" configstatus)" = rw ] || continue
    [ "$(fs_value "$fsid" local.drain)" = nodrain ] || continue
    second=$fsid
    break
  done < <(fs_ids)
  [ -n "${second-}" ]

  old_group=$(eos ns drain list | tr ' ' '\n' | sed -n 's/^max-fs-per-group=//p')
  old_node=$(eos ns drain list | tr ' ' '\n' | sed -n 's/^max-fs-per-node=//p')
  undo eos ns drain set "max-fs-per-group=$old_group"
  undo eos ns drain set "max-fs-per-node=$old_node"
  eos ns drain set max-fs-per-group=1
  eos ns drain set max-fs-per-node=3

  for fsid in "$same" "$second" "$other"; do
    undo eos fs config "$fsid" configstatus=rw
  done

  eos fs config "$same" configstatus=drain
  wait_until 10 drain_state "$same" prepare
  eos fs config "$second" configstatus=drain
  wait_until 10 drain_state "$second" waiting
  [ "$(fs_value "$second" local.drain.waitreason)" = group-limit ]
  [ "$(fs_value "$second" configstatus)" = rw ]
  eos fs config "$other" configstatus=drain
  wait_until 10 drain_state "$other" prepare

  eos fs config "$second" drain=off
  wait_until 10 drain_state "$second" nodrain
  [ "$(fs_value "$second" configstatus)" = rw ]
  eos fs config "$second" configstatus=drain
  wait_until 10 drain_state "$second" waiting
  eos fs config "$same" configstatus=rw
  wait_until 20 drain_started "$second"
  [ "$(fs_value "$second" local.drain.waitreason)" != group-limit ]
}
