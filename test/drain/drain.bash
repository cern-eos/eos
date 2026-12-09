load ../bats/eos

setup() {
  make_testdir
}

teardown() {
  run_undo
  remove_testdir
}

drain_state() {
  [ "$(fs_value "$1" local.drain)" = "$2" ]
}

empty_group() {
  local fsid
  while read -r fsid; do
    [ "$(fs_value "$fsid" schedgroup)" = "$1" ] || continue
    [ "$(eos fs dumpmd "$fsid" --count)" = "num_files=0" ] || return 1
  done < <(fs_ids)
}
