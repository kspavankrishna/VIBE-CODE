# Regression suite. No nixpkgs, no build, runs in about a second:
#
#   nix eval --raw -f SwitchImpactPlannerTest.nix
#
# Prints the number of passing cases, or throws with the name of every failure.

let
  planner = import ./SwitchImpactPlanner.nix;
  inherit (builtins) attrNames concatStringsSep filter length map replaceStrings toJSON tryEval;

  # Build capture text the way CaptureSwitchState.sh writes it.
  quoteBody = text: "|" + replaceStrings [ "\n" ] [ "\n|" ] text;
  capture =
    {
      units ? { },
      dropins ? { },
      masked ? [ ],
      aliases ? { },
      edges ? [ ],
      fstab ? "",
      active ? null,
      boot ? null,
      inhibitors ? { },
      interface ? "systemd 2",
    }:
    planner.parseCapture (
      concatStringsSep "\n" (
        [ "nixos-switch-capture 1" "@toplevel /nix/store/host" "@systemd /s" "@systemconf /c" "@interface" (quoteBody interface) ]
        ++ [ "@inhibitors" (quoteBody (toJSON inhibitors)) ]
        ++ (if boot == null then [ ] else [ "@boot" (quoteBody (toJSON { "org.nixos.bootspec.v1" = boot; })) ])
        ++ (if fstab == "" then [ ] else [ "@fstab" (quoteBody fstab) ])
        ++ map (e: "@edge ${e}") edges
        ++ map (m: "@masked ${m}") masked
        ++ map (a: "@alias ${a} ${aliases.${a}}") (attrNames aliases)
        ++ map (u: "@unit ${u}\n${quoteBody units.${u}}") (attrNames units)
        ++ map (u: "@dropin ${u} overrides.conf\n${quoteBody dropins.${u}}") (attrNames dropins)
        ++ (if active == null then [ ] else [ "@live" ] ++ map (u: "@active ${u} active") active)
        ++ [ "@end" ]
      )
      + "\n"
    );

  service = exec: "[Service]\nExecStart=${exec}\n";
  store = name: "/nix/store/${name}";
  hashA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  hashB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
  mainTarget = "[Unit]\nDescription=Multi-User System\n";

  run = old: new: policy: planner.plan { old = capture old; new = capture new; inherit policy; };
  effect =
    p: unit:
    let
      hit = filter (e: e.name == unit) p.result.effects;
    in
    if hit == [ ] then "none" else (builtins.head hit).effect;
  rules = p: map (f: "${f.severity}:${f.rule}") p.result.findings;
  hasRule = p: r: builtins.elem r (rules p);
  # One service, before and after.
  one =
    before: after:
    effect (run { units."a.service" = before; active = [ "a.service" ]; } { units."a.service" = after; } { }) "a.service";
  compare = a: b: (planner.compareUnits (planner.parseFile a) (planner.parseFile b)).verdict;

  # A database, an app wanted at boot and a worker somebody started by hand.
  dependents = "[Unit]\nRequires=db.service\nAfter=db.service\n";
  stack = exec: {
    units = {
      "db.service" = service exec;
      "app.service" = dependents + service "/app";
      "worker.service" = dependents + service "/worker";
      "pinned.service" = dependents + service "/pinned" + "X-RestartIfChanged=false\n";
      "multi-user.target" = mainTarget;
    };
    edges = [ "wants multi-user.target app.service" "wants multi-user.target db.service" "wants multi-user.target pinned.service" ];
    active = [ "db.service" "app.service" "worker.service" "pinned.service" "multi-user.target" ];
  };
  stackPlan = run (stack "/db1") (stack "/db2");

  socketed = exec: extra: {
    units = {
      "s.service" = service exec + extra;
      "s.socket" = "[Socket]\nListenStream=1\n";
    };
    active = [ "s.service" "s.socket" ];
  };

  mounted = options: device: {
    units = { "a.service" = "[Service]\nExecStart=/a\nWorkingDirectory=/srv/data/a\n"; };
    fstab = "# generated\n/dev/vda / ext4 defaults 0 1\n${device} /srv/data ext4 ${options} 0 2\n";
    active = [ "a.service" "srv-data.mount" ];
  };

  host = exec: capture { units."etcd.service" = service exec; active = [ "etcd.service" ]; };
  rolling = { old = host "/1"; new = host "/2"; };
  idle = { old = host "/1"; new = host "/1"; };

  refuses = v: !(tryEval (builtins.deepSeq v v)).success;

  cases = {
    # Comparison verdicts
    equalUnits = compare (service "/a") (service "/a") == "equal";
    sectionOrderIsIrrelevant = compare "[Unit]\nA=1\n[Service]\nB=1\n" "[Service]\nB=1\n[Unit]\nA=1\n" == "equal";
    valueOrderMatters = compare "[Service]\nA=1\nA=2\n" "[Service]\nA=2\nA=1\n" == "restart";
    descriptionIsCosmetic = compare "[Unit]\nDescription=a\n" "[Unit]\nDescription=b\n" == "equal";
    installIsIgnored = compare "[Install]\nWantedBy=a\n" "[Install]\nWantedBy=b\n" == "equal";
    reloadTriggers = compare "[Unit]\nX-Reload-Triggers=a\n" "[Unit]\nX-Reload-Triggers=b\n" == "reload";
    execReloadChanged = compare "[Service]\nA=1\nExecReload=a\n" "[Service]\nA=1\nExecReload=b\n" == "reload";
    execReloadRemoved = compare "[Service]\nA=1\nExecReload=a\n" "[Service]\nA=1\n" == "equal";
    mountOptions = compare "[Mount]\nOptions=a\n" "[Mount]\nOptions=b\n" == "reload";
    mountOptionsAdded = compare "[Mount]\nWhat=a\n" "[Mount]\nWhat=a\nOptions=b\n" == "restart";
    newSection = compare "[Unit]\nA=1\n" "[Unit]\nA=1\n[Socket]\nB=1\n" == "restart";
    emptyAssignmentResets = compare "[Service]\nA=0\nA=\nA=1\n" "[Service]\nA=9\nA=\nA=1\n" == "equal";
    continuationLines = compare "[Service]\nA=x \\\n  y\n" "[Service]\nA=x \\\n  z\n" == "restart";

    # Actions
    plainChangeRestarts = one (service "/1") (service "/2") == "restart";
    reloadIfChanged = one (service "/1") (service "/2" + "X-ReloadIfChanged=true\n") == "reload";
    restartIfChangedFalse = one (service "/1") (service "/2" + "X-RestartIfChanged=false\n") == "stale";
    refuseManualStop = one (service "/1") ("[Unit]\nRefuseManualStop=yes\n" + service "/2") == "stale";
    changeBehindSemicolonIsHidden = one (service "/sh -c 'a ; b'") (service "/sh -c 'a ; c'") == "hidden";
    changeBehindHashIsHidden = one (service "/x --tint #fff") (service "/x --tint #000") == "hidden";
    leadingQuoteProtectsSemicolon = one "[Service]\nEnvironment=\"A=1 ; 2\"\n" "[Service]\nEnvironment=\"A=1 ; 3\"\n" == "restart";
    removedStops = effect (run { units."a.service" = service "/a"; active = [ "a.service" ]; } { } { }) "a.service" == "stop";
    maskedStops = effect (run { units."a.service" = service "/a"; active = [ "a.service" ]; } { masked = [ "a.service" ]; } { }) "a.service" == "stop";
    removedButKept = effect (run { units."a.service" = "[Unit]\nX-StopOnRemoval=false\n"; active = [ "a.service" ]; } { } { }) "a.service" == "orphaned";
    inactiveIsLeftAlone = effect (run { units."a.service" = service "/1"; active = [ "b.service" ]; } { units."a.service" = service "/2"; } { }) "a.service" == "none";
    sliceNeedsNoRestart = effect (run { units."a.slice" = "[Slice]\nA=1\n"; active = [ "a.slice" ]; } { units."a.slice" = "[Slice]\nA=2\n"; } { }) "a.slice" == "daemon-reload";
    socketIsNotApplied = hasRule (run { units."a.socket" = "[Socket]\nA=1\n"; active = [ "a.socket" ]; } { units."a.socket" = "[Socket]\nA=2\n"; } { }) "warn:socket-change-unapplied";
    dropinChangeRestarts =
      effect (run { units."a.service" = service "/a"; dropins."a.service" = "[Service]\nNice=1\n"; active = [ "a.service" ]; }
        { units."a.service" = service "/a"; dropins."a.service" = "[Service]\nNice=2\n"; } { }) "a.service" == "restart";
    templateInstance =
      effect (run { units."w@.service" = service "/1"; active = [ "w@7.service" ]; } { units."w@.service" = service "/2"; } { }) "w@7.service" == "restart";

    # Sockets
    socketTakesOver = effect (run (socketed "/1" "") (socketed "/2" "") { }) "s.service" == "on-demand";
    socketOptOut = let n = "X-NotSocketActivated=true\n"; in effect (run (socketed "/1" n) (socketed "/2" n) { }) "s.service" == "restart";

    # Propagation
    dependentRestarts = effect (stackPlan { }) "app.service" == "restart";
    dependentIsStranded = effect (stackPlan { }) "worker.service" == "stranded";
    strandedBlocks = !(stackPlan { }).result.ok;
    optOutDoesNotHelpDependents = hasRule (stackPlan { }) "warn:protection-bypassed";
    restartModeKeepsDependents =
      let
        soft = exec: let s = stack exec; in s // { units = s.units // { "db.service" = service exec + "X-StopIfChanged=false\n"; }; };
      in
      effect (run (soft "/1") (soft "/2") { }) "worker.service" == "restart";
    timerBringsItBack =
      let
        withTimer = exec: let s = stack exec; in s // {
          units = s.units // { "worker.timer" = "[Timer]\nOnCalendar=daily\n"; };
          active = s.active ++ [ "worker.timer" ];
        };
      in
      effect (run (withTimer "/1") (withTimer "/2") { }) "worker.service" == "on-demand";

    # Mounts
    optionsRemount = effect (run (mounted "ro" "/dev/vdb") (mounted "rw" "/dev/vdb") { }) "srv-data.mount" == "reload";
    deviceChangeRestarts = effect (run (mounted "ro" "/dev/vdb") (mounted "ro" "/dev/vdc") { }) "srv-data.mount" == "restart";
    mountTakesServiceDown = effect (run (mounted "ro" "/dev/vdb") (mounted "ro" "/dev/vdc") { }) "a.service" == "restart";
    escapes = map planner.escapePath [ "/" "/srv/my-data" "/.cache//x" "/a b" ] == [ "-" "srv-my\\x2ddata" "\\x2ecache-x" "a\\x20b" ];

    # Inference without a live list
    handStartedOnlyWarns =
      let
        quiet = exec: removeAttrs (stack exec) [ "active" ];
        p = run (quiet "/1") (quiet "/2");
      in
      (p { }).result.ok && !(p { failOnPossible = true; }).result.ok;

    # Explanations
    versionBump =
      let
        p = run { units."a.service" = service "${store "${hashA}-redis-8.0"}/bin/r"; active = [ "a.service" ]; } { units."a.service" = service "${store "${hashB}-redis-8.2"}/bin/r"; } { };
      in
      map (c: c.cause) p.result.causes == [ "redis-8.0 -> redis-8.2" ];
    valuesStayPrivate =
      let
        p = policy: run { units."a.service" = "[Service]\nEnvironment=K=old-value\n"; active = [ "a.service" ]; } { units."a.service" = "[Service]\nEnvironment=K=new-value\n"; } policy;
        leaks = policy: length (filter builtins.isList (builtins.split "new-value" ((p policy).json + (p policy).markdown))) > 0;
      in
      !(leaks { }) && leaks { showValues = true; };

    # Whole system
    kernelNeedsReboot =
      let b = kernel: { boot = { inherit kernel; initrd = "i"; kernelParams = [ ]; }; }; in
      hasRule (run (b "1") (b "2") { }) "warn:reboot-required";
    inhibitorRefuses = hasRule (run { inhibitors.dbus = "broker"; } { inhibitors.dbus = "dbus"; } { }) "error:switch-refused";
    newInhibitorIsFine = (run { } { inhibitors.dbus = "dbus"; } { }).result.ok;
    interfaceRefuses = hasRule (run { interface = "systemd 2"; } { interface = "systemd 3"; } { }) "error:switch-refused";

    # Policy
    protectedBlocks = hasRule (stackPlan { protected = [ "db.*" ]; }) "error:protected-interrupted";
    typoInPatternBlocks = hasRule (stackPlan { protected = [ "postgres.service" ]; }) "error:unmatched-pattern";
    waiverApplies = (stackPlan { waivers = [ { rule = "stranded"; unit = "worker.service"; reason = "restarted by its own deploy"; } ]; }).result.ok;
    unusedWaiverIsReported = hasRule (stackPlan { waivers = [ { rule = "stale"; reason = "old"; } ]; }) "warn:unused-waiver";
    budget = hasRule (stackPlan { maxInterruptions = 1; }) "error:interruption-budget";
    unknownOptionThrows = refuses (stackPlan { protectd = [ ]; }).result.ok;
    unknownRuleThrows = refuses (stackPlan { rules.stranding = "off"; }).result.ok;
    waiverNeedsReason = refuses (stackPlan { waivers = [ { rule = "stranded"; } ]; }).result.ok;
    gateThrows = refuses (stackPlan { }).gate;

    # Input checks
    truncatedCapture = refuses (planner.parseCapture "nixos-switch-capture 1\n@toplevel /x\n");
    notACapture = refuses (planner.parseCapture "hello\n");
    mixedCoverage = refuses (planner.plan { old = capture { }; new = capture { } // { coverage = "declared"; }; }).result;

    # Fleet
    quorum =
      (planner.planFleet { hosts = { a = rolling; b = rolling; c = rolling; d = idle; }; concurrency."etcd.service" = 1; }).result.waves
      == [ [ "a" "d" ] [ "b" ] [ "c" ] ];
    waveSize = (planner.planFleet { hosts = { a = idle; b = idle; c = idle; }; maxHostsPerWave = 2; }).result.waves == [ [ "a" "b" ] [ "c" ] ];
    blockedHostIsLeftOut =
      let
        f = planner.planFleet { hosts = { a = rolling // { policy.protected = [ "etcd.service" ]; }; b = rolling; }; concurrency."etcd.service" = 1; };
      in
      f.result.blocked == [ "a" ] && f.result.waves == [ [ "b" ] ] && refuses f.gate;
    zeroConcurrencyThrows = refuses (planner.planFleet { hosts = { }; concurrency.x = 0; }).result;
  };

  failed = filter (name: !cases.${name}) (attrNames cases);
in
if failed == [ ] then
  "${toString (length (attrNames cases))} cases passed\n"
else
  throw "failed: ${concatStringsSep ", " failed}"
