# SwitchImpactPlanner.nix
#
# Predicts what `nixos-rebuild switch` will do to running services, before the
# deploy. No nixpkgs import, no dependencies beyond builtins. See README.md.
#
#   planner = import ./SwitchImpactPlanner.nix;
#   planner.plan { old = ...; new = ...; policy = { ... }; }

let
  inherit (builtins)
    all any attrNames attrValues concatLists concatMap concatStringsSep elem
    elemAt filter foldl' fromJSON genericClosure groupBy head
    intersectAttrs isList isString length listToAttrs map mapAttrs
    match removeAttrs replaceStrings split stringLength substring tail toJSON
    unsafeDiscardStringContext
    ;

  schema = "switch-impact-planner/1";

  # ---------------------------------------------------------------------------
  # Small helpers
  # ---------------------------------------------------------------------------

  toSet = names: listToAttrs (map (name: { inherit name; value = true; }) names);
  unique = names: attrNames (toSet names);
  optional = cond: value: if cond then [ value ] else [ ];
  hasPrefix = p: s: substring 0 (stringLength p) s == p;
  hasSuffix =
    p: s:
    let
      n = stringLength s - stringLength p;
    in
    n >= 0 && substring n (-1) s == p;
  strings = filter isString;
  lines = text: strings (split "\n" text);
  words = text: filter (w: w != "") (strings (split "[ \t\r\n]+" text));
  genAttrs = names: f: listToAttrs (map (name: { inherit name; value = f name; }) names);

  isSpace = c: c == " " || c == "\t" || c == "\r";
  # Trimming by index, not by regex. Unit files carry PATH lines of several
  # kilobytes and a greedy ".*" over those is where evaluators run out of stack.
  trimLeft =
    s:
    let
      n = stringLength s;
      go = i: if i < n && isSpace (substring i 1 s) then go (i + 1) else i;
      i = go 0;
    in
    if i == 0 then s else substring i (-1) s;
  trimRight =
    s:
    let
      go = n: if n > 0 && isSpace (substring (n - 1) 1 s) then go (n - 1) else n;
      n = go (stringLength s);
    in
    if n == stringLength s then s else substring 0 n s;
  trim = s: trimLeft (trimRight s);

  # Unit name globs: "*" and "?" only. Everything else is literal.
  globToRegex =
    replaceStrings
      [ "\\" "." "+" "(" ")" "[" "]" "{" "}" "^" "$" "|" "*" "?" ]
      [ "\\\\" "\\." "\\+" "\\(" "\\)" "\\[" "\\]" "\\{" "\\}" "\\^" "\\$" "\\|" ".*" "." ];
  globMatches = pattern: name: match (globToRegex pattern) name != null;
  matchesAny = patterns: name: any (p: globMatches p name) patterns;

  templateOf =
    name:
    let
      m = match "(.*)@[^.]*\\.(.*)" name;
    in
    if m == null then null else "${elemAt m 0}@.${elemAt m 1}";
  isTemplate = name: match ".*@\\.[a-z]+" name != null;
  baseNameOfUnit =
    name:
    let
      m = match "(.*)\\.[a-z]*" name;
    in
    if m == null then name else elemAt m 0;

  # systemd-escape --path, for the ASCII range systemd unit names live in.
  printable = " !\"#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_`abcdefghijklmnopqrstuvwxyz{|}~";
  hexDigit = n: substring n 1 "0123456789abcdef";
  escapeTable =
    let
      chars = builtins.genList (i: {
        name = substring i 1 printable;
        value = "\\x${hexDigit ((i + 32) / 16)}${hexDigit (i + 32 - ((i + 32) / 16) * 16)}";
      }) (stringLength printable);
    in
    listToAttrs (filter (c: match "[a-zA-Z0-9:_./]" c.name == null) chars);
  escapePath =
    path:
    let
      parts = filter (p: p != "" && p != ".") (strings (split "/" path));
      escaped = replaceStrings (attrNames escapeTable) (attrValues escapeTable) (concatStringsSep "/" parts);
      dashed = replaceStrings [ "/" ] [ "-" ] escaped;
    in
    if parts == [ ] then
      "-"
    else if hasPrefix "." dashed then
      "\\x2e" + substring 1 (-1) dashed
    else
      dashed;

  # ---------------------------------------------------------------------------
  # Unit file parsing
  #
  # switch-to-configuration does not read units the way systemd does. It uses a
  # generic INI parser with inline comments switched on, so in the eyes of the
  # comparison everything after " ;" or " #" does not exist. We keep both views:
  # `cooked` is what the switch compares, `raw` is what systemd runs.
  # ---------------------------------------------------------------------------

  cookValue =
    let
      cutComment = s: head (split "[ \t][#;]" s);
      # Index of the piece that closes the quote, skipping backslash escapes.
      closing = pieces: i: if i + 1 >= length pieces then null else if hasSuffix "\\" (elemAt pieces i) then closing pieces (i + 1) else i;
      go =
        first: s:
        let
          q = substring 0 1 s;
          pieces = strings (split q (substring 1 (-1) s));
          end = closing pieces 0;
          take = builtins.genList (elemAt pieces) (end + 1);
          body = concatStringsSep q take;
          rest = substring (stringLength body + 2) (-1) s;
        in
        if s == "" then
          ""
        else if q == "\"" || q == "'" then
          if end == null then substring 1 (-1) s else body + go false rest
        else
          (if first then trim else trimRight) (cutComment s);
    in
    s: go true (trimLeft s);

  # One file: section -> key -> { cooked = [ .. ]; raw = [ .. ]; clears = bool; }
  parseFile =
    text:
    let
      folded = replaceStrings [ "\\\n" ] [ "" ] ("\n" + text);
      pieces = split "\n[ \t]*\\[([^]\n]+)][^\n]*" folded;
      count = (length pieces - 1) / 2;
      sections = builtins.genList (i: {
        name = trim (head (elemAt pieces (2 * i + 1)));
        entries = concatMap parseLine (lines (elemAt pieces (2 * i + 2)));
      }) count;
      parseLine =
        line:
        let
          l = trimLeft line;
          c = substring 0 1 l;
          key = head (split "=" l);
        in
        if l == "" || c == "#" || c == ";" || key == l then
          [ ]
        else
          [
            {
              key = trimRight key;
              value = trim (substring (stringLength key + 1) (-1) l);
            }
          ];
      # An empty assignment drops everything before it, as in "ExecStart=".
      afterLastEmpty = foldl' (acc: v: if v == "" then [ ] else acc ++ [ v ]) [ ];
      collect =
        entries:
        let
          cooked = map (e: cookValue e.value) entries;
          clears = elem "" cooked;
        in
        {
          # The switch walks a repeated key once per occurrence and appends the
          # full list each time, unless an empty assignment resets it. It looks
          # like a bug, yet it decides whether "K=" + "K=v" equals "K=v", so a
          # faithful verdict has to repeat it.
          cooked = if clears then afterLastEmpty cooked else concatMap (_: cooked) entries;
          raw = afterLastEmpty (map (e: e.value) entries);
          inherit clears;
        };
    in
    mapAttrs (_: group: mapAttrs (_: collect) (groupBy (e: e.key) (concatMap (s: s.entries) group))) (
      groupBy (s: s.name) (filter (s: s.name != "Install") sections)
    );

  mergeKey =
    a: b:
    if b.clears then
      b
    else
      {
        cooked = a.cooked ++ b.cooked;
        raw = a.raw ++ b.raw;
        clears = a.clears;
      };
  mergeSection = a: b: a // b // mapAttrs (k: v: mergeKey v b.${k}) (intersectAttrs b a);
  mergeUnit = a: b: a // b // mapAttrs (s: v: mergeSection v b.${s}) (intersectAttrs b a);

  rawValues = info: section: key: (info.${section} or { }).${key}.raw or [ ];
  unitWords = info: key: concatMap words (rawValues info "Unit" key);

  isTrue = v: v == "1" || v == "yes" || v == "true" || v == "on";
  unitBool =
    info: section: key: default:
    let
      vals = (info.${section} or { }).${key}.cooked or [ ];
    in
    if vals == [ ] then default else isTrue (elemAt vals (length vals - 1));

  # ---------------------------------------------------------------------------
  # Comparison, same verdicts as compare_units in switch-to-configuration-ng
  # ---------------------------------------------------------------------------

  ignoredUnitKeys = toSet [
    "X-Reload-Triggers" "Description" "Documentation" "OnFailure" "OnSuccess"
    "OnFailureJobMode" "IgnoreOnIsolate" "StopWhenUnneeded" "RefuseManualStart"
    "RefuseManualStop" "AllowIsolate" "CollectMode" "SourcePath"
  ];

  compareUnits =
    old: new:
    let
      addedSections = filter (s: !(old ? ${s})) (attrNames new);
      keyChange =
        section: key:
        let
          o = old.${section}.${key} or null;
          n = new.${section}.${key} or null;
          ignored = section == "Unit" && ignoredUnitKeys ? ${key};
          reloads =
            (section == "Unit" && key == "X-Reload-Triggers")
            || (section == "Service" && key == "ExecReload")
            || (section == "Mount" && key == "Options" && o != null);
          unquote = replaceStrings [ "\"" "'" ] [ "" "" ];
          verdict =
            if o == null then
              if reloads then "reload" else if ignored then "none" else "restart"
            else if n == null then
              # Losing ExecReload or an ignored key does not touch the process.
              if ignored || (section == "Service" && key == "ExecReload") then "none" else "restart"
            else if o.cooked != n.cooked then
              if reloads then "reload" else if ignored then "none" else "restart"
            else if !ignored && map unquote o.raw != map unquote n.raw then
              "hidden"
            else
              "none";
        in
        optional (verdict != "none") {
          inherit section key verdict;
          old = if o == null then [ ] else o.raw;
          new = if n == null then [ ] else n.raw;
        };
      structural = section: {
        inherit section;
        key = "";
        verdict = "restart";
        old = [ ];
        new = [ ];
      };
      onlyExecReload = s: attrNames s == [ "ExecReload" ];
      perSection =
        section:
        let
          o = old.${section} or { };
          n = new.${section} or { };
          keys = unique (attrNames o ++ attrNames n);
          changes = concatMap (keyChange section) keys;
          appeared = !(old ? ${section});
          vanished = !(new ? ${section});
        in
        if (appeared || vanished) && section != "Unit" && !(section == "Service" && onlyExecReload (if appeared then n else o)) then
          # A whole section came or went. That restarts even when it is empty.
          if changes == [ ] then [ (structural section) ] else map (c: c // { verdict = "restart"; }) changes
        else
          changes;
      changes =
        concatMap perSection (unique (attrNames old ++ attrNames new))
        ++ optional (length addedSections > 1) (structural (concatStringsSep "+" addedSections));
      has = v: any (c: c.verdict == v) changes;
    in
    {
      verdict =
        if has "restart" then
          "restart"
        else if has "reload" then
          "reload"
        else
          "equal";
      changes = filter (c: c.verdict != "hidden") changes;
      hidden = filter (c: c.verdict == "hidden") changes;
    };

  # ---------------------------------------------------------------------------
  # Why did it change: store path aware diff of one key
  # ---------------------------------------------------------------------------

  storeSplit =
    text:
    let
      pieces = split "/nix/store/([0-9a-z]{32})-([0-9a-zA-Z+._?=-]+)" text;
      refs = filter isList pieces;
    in
    {
      skeleton = concatStringsSep "<store>" (strings pieces);
      names = map (r: elemAt r 1) refs;
      hashes = map head refs;
    };

  explainChange =
    showValues: change:
    let
      o = storeSplit (concatStringsSep "\n" change.old);
      n = storeSplit (concatStringsSep "\n" change.new);
      pairs = filter (p: p.old != p.new || p.rebuilt) (
        builtins.genList (i: {
          old = elemAt o.names i;
          new = elemAt n.names i;
          rebuilt = elemAt o.hashes i != elemAt n.hashes i;
        }) (length o.names)
      );
      sameShape = o.skeleton == n.skeleton && length o.names == length n.names;
      upgraded = filter (p: p.old != p.new) pairs;
      kind =
        if change.key == "" then
          "section"
        else if change.old == [ ] then
          "added"
        else if change.new == [ ] then
          "removed"
        else if !sameShape then
          "edited"
        else if upgraded != [ ] then
          "version"
        else
          "rebuilt";
      strip = values: substring 0 400 (concatStringsSep " | " (map (v: (storeSplitNamed v)) values));
      storeSplitNamed = v: concatStringsSep "" (map (p: if isList p then "<${elemAt p 1}>" else p) (split "/nix/store/([0-9a-z]{32})-([0-9a-zA-Z+._?=-]+)" v));
      envNames = values: unique (concatMap (v: let m = match "\"?([A-Za-z_][A-Za-z0-9_]*)=.*" v; in if m == null then [ ] else m) values);
      changedValues = (filter (v: !(elem v change.new)) change.old) ++ (filter (v: !(elem v change.old)) change.new);
    in
    {
      inherit (change) section key;
      inherit kind;
      causes =
        if kind == "version" || kind == "rebuilt" then
          unique (map (p: if p.old == p.new then "${p.old} (same version, new build or content)" else "${p.old} -> ${p.new}") pairs)
        else
          [ ];
      variables = if change.key == "Environment" then envNames changedValues else [ ];
    }
    # Unit values can hold things that do not belong in a pull request comment,
    # so literal text is printed only when the policy asks for it.
    // (if showValues then { old = strip change.old; new = strip change.new; } else { });

  # ---------------------------------------------------------------------------
  # Snapshots
  #
  # coverage = "complete": every unit file on disk, from CaptureSwitchState.sh.
  # coverage = "declared": only what the NixOS module system wrote, from an
  # evaluated config. Needs no build, cannot see units shipped inside packages.
  # ---------------------------------------------------------------------------

  plainString = value: unsafeDiscardStringContext (toString value);

  snapshotOf =
    config:
    let
      units = config.systemd.units;
      names = attrNames units;
      strategy = name: units.${name}.overrideStrategy or "asDropinIfExists";
      whole = filter (n: strategy n != "asDropin") names;
      partial = filter (n: strategy n == "asDropin") names;
      enabled = name: units.${name}.enable or true;
      textOf = name: let t = units.${name}.text or null; in if t == null then "" else unsafeDiscardStringContext t;
      edgesOf = kind: attr: concatMap (to: map (from: { inherit kind from to; }) (units.${to}.${attr} or [ ])) names;
      container = config.boot.isContainer or false;
      etc = config.environment.etc;
    in
    {
      inherit schema;
      coverage = "declared";
      label = plainString (config.networking.hostName or "nixos");
      files = genAttrs (filter enabled whole) textOf;
      masked = filter (n: !(enabled n)) whole;
      dropins = genAttrs partial (name: [
        {
          name = "overrides.conf";
          masked = !(enabled name);
          text = if enabled name then textOf name else "";
        }
      ]);
      aliases =
        listToAttrs (concatMap (to: map (name: { inherit name; value = to; }) (units.${to}.aliases or [ ])) names)
        // { "default.target" = config.systemd.defaultUnit or "multi-user.target"; };
      edges = edgesOf "wants" "wantedBy" ++ edgesOf "requires" "requiredBy" ++ edgesOf "upholds" "upheldBy";
      fstab = if etc ? fstab && etc.fstab.text != null then unsafeDiscardStringContext etc.fstab.text else "";
      boot =
        if container then
          null
        else
          {
            kernel = plainString config.boot.kernelPackages.kernel;
            initrd = plainString (config.system.build.initialRamdisk or "");
            kernelParams = map plainString config.boot.kernelParams;
          };
      interface = "systemd ${toString (config.systemd.package.interfaceVersion or "")}";
      inhibitors = mapAttrs (_: plainString) (config.system.switch.inhibitors or { });
      systemd = plainString config.systemd.package;
      systemConf = if etc ? "systemd/system.conf" then plainString etc."systemd/system.conf".source else "";
      packages = unique (map plainString config.systemd.packages);
      active = null;
    };

  # Parses the text written by CaptureSwitchState.sh.
  parseCapture =
    text:
    let
      blocks = map (
        b:
        let
          header = head (split "\n" b);
          body = replaceStrings [ "\n|" ] [ "\n" ] (substring (stringLength header) (-1) b);
          w = words header;
        in
        {
          tag = if w == [ ] then "" else head w;
          args = if w == [ ] then [ ] else tail w;
          text = if body == "" then "" else substring 1 (-1) body + "\n";
        }
      ) (strings (split "\n@" text));
      byTag = groupBy (b: b.tag) blocks;
      every = tag: byTag.${tag} or [ ];
      arg = i: b: if length b.args > i then elemAt b.args i else "";
      first = tag: default: f: if every tag == [ ] then default else f (head (every tag));
      bootspec = first "boot" null (b: (fromJSON b.text)."org.nixos.bootspec.v1" or null);
      toplevel = first "toplevel" "" (arg 0);
      dropin = masked: b: {
        unit = arg 0 b;
        name = arg 1 b;
        inherit masked;
        inherit (b) text;
      };
    in
    if length blocks < 2 || (head blocks).tag != "nixos-switch-capture" || arg 0 (head blocks) != "1" then
      throw "SwitchImpactPlanner: not a version 1 capture, expected the output of CaptureSwitchState.sh"
    else if every "end" == [ ] then
      throw "SwitchImpactPlanner: capture is truncated, the closing @end marker is missing"
    else
      {
        inherit schema;
        coverage = "complete";
        label = baseNameOf toplevel;
        files = listToAttrs (map (b: { name = arg 0 b; value = b.text; }) (every "unit"));
        masked = map (arg 0) (every "masked");
        dropins = mapAttrs (_: ds: builtins.sort (a: b: a.name < b.name) (map (d: removeAttrs d [ "unit" ]) ds)) (
          groupBy (d: d.unit) (map (dropin false) (every "dropin") ++ map (dropin true) (every "maskeddropin"))
        );
        aliases = listToAttrs (map (b: { name = arg 0 b; value = arg 1 b; }) (every "alias"));
        edges = map (b: { kind = arg 0 b; from = arg 1 b; to = arg 2 b; }) (every "edge");
        fstab = first "fstab" "" (b: b.text);
        boot =
          if bootspec == null then
            null
          else
            {
              kernel = bootspec.kernel or "";
              initrd = bootspec.initrd or "";
              kernelParams = bootspec.kernelParams or [ ];
            };
        interface = first "interface" "" (b: trim (replaceStrings [ "\n" ] [ "" ] b.text));
        inhibitors = first "inhibitors" { } (b: fromJSON b.text);
        systemd = first "systemd" "" (arg 0);
        systemConf = first "systemconf" "" (arg 0);
        packages = [ ];
        active = if every "live" == [ ] then null else listToAttrs (map (b: { name = arg 0 b; value = arg 1 b; }) (every "active"));
      };

  readCapture = path: parseCapture (unsafeDiscardStringContext (builtins.readFile path));

  readSnapshot =
    path:
    let
      s = fromJSON (unsafeDiscardStringContext (builtins.readFile path));
    in
    if (s.schema or null) == schema then s else throw "SwitchImpactPlanner: ${toString path} is not a ${schema} snapshot";

  # Text of `systemctl list-units --all --plain --no-legend`, or one name per line.
  parseActiveUnits =
    text:
    listToAttrs (
      concatMap (
        line:
        let
          w = words (replaceStrings [ "●" "*" ] [ "" "" ] line);
        in
        optional (w != [ ]) {
          name = head w;
          value = if length w >= 3 then elemAt w 2 else "active";
        }
      ) (lines text)
    );

  withActiveUnits = active: snapshot: snapshot // { active = if isString active then parseActiveUnits active else active; };

  # NixOS module: every generation carries its own snapshot in /etc, so the next
  # deploy can diff against what is really on the host.
  module =
    { config, ... }:
    {
      environment.etc."switch-impact/snapshot.json".text = toJSON (snapshotOf config);
    };

  # ---------------------------------------------------------------------------
  # Indexed view over a snapshot
  # ---------------------------------------------------------------------------

  # These targets are up on every booted system. Starting points for deciding
  # what is probably running when there is no list of active units.
  alwaysActiveTargets = [
    "sysinit.target" "basic.target" "multi-user.target" "local-fs.target"
    "remote-fs.target" "swap.target" "sockets.target" "timers.target"
    "paths.target" "slices.target" "getty.target"
  ];

  parseFstab =
    text:
    concatMap (
      line:
      let
        w = words line;
        get = i: if length w > i then elemAt w i else "";
      in
      # Any "#" skips the line, exactly like the switch does it.
      optional (length (split "#" line) == 1 && length w >= 3) {
        device = get 0;
        mountpoint = get 1;
        fsType = get 2;
        options = get 3;
      }
    ) (lines text);

  index =
    snapshot:
    let
      masked = toSet snapshot.masked;
      dropinsFor = name: snapshot.dropins.${name} or [ ];
      # In a declared snapshot a drop-in without a unit means the unit itself
      # ships in a package, so it exists even though its text is unknown.
      exists = name: snapshot.files ? ${name} || masked ? ${name} || (snapshot.coverage == "declared" && snapshot.dropins ? ${name});
      present = name: exists name && !(masked ? ${name});
      resolve =
        let
          go = depth: name: if depth > 8 || !(snapshot.aliases ? ${name}) then name else go (depth + 1) snapshot.aliases.${name};
        in
        go 0;
      parsedFiles = mapAttrs (_: parseFile) snapshot.files;
      parsedDropins = mapAttrs (_: map (d: if d.masked then { } else parseFile d.text)) snapshot.dropins;
      parse =
        name: base:
        foldl' mergeUnit (parsedFiles.${base} or { }) (
          (parsedDropins.${base} or [ ]) ++ (if name == base then [ ] else parsedDropins.${name} or [ ])
        );
      baseOf =
        name:
        let
          t = templateOf name;
        in
        if exists name || t == null then name else t;

      edges = map (e: e // { from = resolve e.from; to = resolve e.to; }) snapshot.edges;
      activeNames = if snapshot.active == null then [ ] else attrNames snapshot.active;
      instances = filter (n: templateOf n != null && !(isTemplate n)) (
        map (e: e.to) edges ++ attrNames snapshot.dropins ++ activeNames
      );
      instantiated = toSet (map templateOf instances);
      names = filter (n: !(snapshot.aliases ? ${n}) && !(isTemplate n && instantiated ? ${n})) (
        unique (attrNames snapshot.files ++ snapshot.masked ++ attrNames snapshot.dropins ++ filter (n: exists (baseOf n)) instances)
      );
      infos = genAttrs names (n: parse n (baseOf n));
      info = name: infos.${name} or (parse name (baseOf name));

      fstab = filter (f: f.fsType != "swap") (parseFstab snapshot.fstab);
      swaps = map (f: f.device) (filter (f: f.fsType == "swap") (parseFstab snapshot.fstab));
      mounts = listToAttrs (map (f: { name = f.mountpoint; value = f; }) fstab);

      # Mounts a unit needs: RequiresMountsFor= plus what systemd derives from
      # directory settings. Each of these is a real Requires= on the mount.
      neededPaths =
        i:
        let
          svc = key: concatMap words (rawValues i "Service" key);
          under = root: key: map (d: "${root}/${head (split ":" d)}") (svc key);
        in
        filter (hasPrefix "/") (
          unitWords i "RequiresMountsFor" ++ svc "WorkingDirectory" ++ svc "RootDirectory"
          ++ under "/var/lib" "StateDirectory" ++ under "/var/cache" "CacheDirectory" ++ under "/var/log" "LogsDirectory"
        );
      requiredMounts =
        i:
        concatMap (
          path:
          map (m: "${escapePath m}.mount") (filter (m: m == "/" || path == m || hasPrefix "${m}/" path) (attrNames mounts))
        ) (neededPaths i);

      # { dependent, on, via }: when `on` stops, systemd stops `dependent`.
      stopEdges = concatLists [
        (concatMap (
          name:
          let
            i = info name;
            from = key: map (on: { dependent = name; on = resolve on; via = key; }) (unitWords i key);
          in
          from "Requires" ++ from "Requisite" ++ from "BindsTo" ++ from "PartOf" ++ from "StopPropagatedFrom"
          ++ map (on: { dependent = name; inherit on; via = "RequiresMountsFor"; }) (requiredMounts i)
          ++ map (d: { dependent = resolve d; on = name; via = "PropagatesStopTo"; }) (unitWords i "PropagatesStopTo")
        ) names)
        (map (e: { dependent = e.from; on = e.to; via = "Requires"; }) (filter (e: e.kind == "requires") edges))
      ];
      stopEdgesOn = groupBy (e: e.on) stopEdges;

      linked = groupBy (e: e.from) edges;
      pulls =
        name:
        let
          i = info name;
        in
        map (e: e.to) (linked.${name} or [ ])
        ++ (if infos ? ${name} then map resolve (concatMap (unitWords i) [ "Wants" "Requires" "BindsTo" "Upholds" ]) else [ ]);
      # Everything a start job on `roots` pulls in.
      pulledInBy =
        roots:
        toSet (
          map (x: x.key) (genericClosure {
            startSet = map (key: { inherit key; }) (unique (map resolve roots));
            operator = x: map (key: { inherit key; }) (pulls x.key);
          })
        );

      defaultTarget = resolve "default.target";
      bootRoots = alwaysActiveTargets ++ [ defaultTarget ];
      reachable = pulledInBy bootRoots;
      isOneshotJob = name: let i = info name; in lastValue i "Type" == "oneshot" && !(unitBool i "Service" "RemainAfterExit" false);
      lastValue = i: key: let v = rawValues i "Service" key; in if v == [ ] then "" else elemAt v (length v - 1);

      # active    the host said so
      # likely    pulled in at boot and long running
      # possible  socket, timer or hand started, or a oneshot caught mid run
      # inactive  the host said it is not running
      liveness =
        name:
        if snapshot.active != null then
          if elem (snapshot.active.${name} or "inactive") [ "active" "activating" ] then "active" else "inactive"
        else if masked ? ${name} then
          "inactive"
        else if reachable ? ${name} && !(hasSuffix ".service" name && isOneshotJob name) then
          "likely"
        else
          "possible";

      # Units that start `name` on demand.
      triggersOf =
        let
          triggers = concatMap (
            t:
            let
              i = info t;
              explicit = concatMap (s: concatMap words (rawValues i s.section s.key)) [
                { section = "Socket"; key = "Service"; }
                { section = "Timer"; key = "Unit"; }
                { section = "Path"; key = "Unit"; }
              ];
              targets = if explicit == [ ] then [ "${baseNameOfUnit t}.service" ] else explicit;
            in
            map (unit: { trigger = t; unit = resolve unit; }) targets
          ) (filter (n: present (baseOf n) && any (s: hasSuffix s n) [ ".socket" ".timer" ".path" ]) names);
          byUnit = groupBy (x: x.unit) triggers;
        in
        name: map (x: x.trigger) (byUnit.${name} or [ ]);
    in
    {
      inherit
        snapshot exists present parse baseOf dropinsFor names info mounts swaps
        stopEdgesOn pulledInBy bootRoots liveness isOneshotJob triggersOf resolve
        ;
    };

  # ---------------------------------------------------------------------------
  # The per unit decision, mirroring collect_unit_changes and
  # handle_modified_unit in switch-to-configuration-ng
  # ---------------------------------------------------------------------------

  suspendTargets = [ "suspend.target" "hibernate.target" "hybrid-sleep.target" ];
  appliedByDaemonReload =
    name:
    elem name [ "sysinit.target" "basic.target" "multi-user.target" "graphical.target" ]
    || hasSuffix ".path" name || hasSuffix ".slice" name;

  decide =
    old: new: name:
    let
      template = templateOf name;
      viaTemplate = template != null && !(old.exists name) && !(new.exists name);
      base = if viaTemplate then template else name;
      realDropin = state: any (d: !d.masked) (state.dropinsFor name);
      dropinsRemoved = viaTemplate && realDropin old && !(realDropin new);
      oldInfo = old.parse name base;
      newInfo = new.parse name base;
      cmp = compareUnits oldInfo newInfo;

      base0 = {
        inherit name;
        action = "none";
        stops = [ ];
        starts = [ ];
        changes = [ ];
        hidden = [ ];
      };
      modified = base0 // { inherit (cmp) changes hidden; };

      socketNames =
        let
          listed = concatMap words (rawValues newInfo "Service" "Sockets");
          stem = baseNameOfUnit base;
          plain = if hasSuffix "@" stem then substring 0 (stringLength stem - 1) stem else stem;
        in
        if listed == [ ] then [ "${plain}.socket" ] else listed;
      liveSocket = s: old.exists (old.baseOf s) && old.liveness s != "inactive" && (old.snapshot.active != null || old.liveness s == "likely");
      liveSockets = filter liveSocket socketNames;
      restartedSockets = filter new.exists liveSockets;
      socketActivated =
        (restartedSockets != [ ] || any (s: !(liveSocket s) && new.exists s) socketNames)
        && !(unitBool newInfo "Service" "X-NotSocketActivated" false);

      changed =
        if appliedByDaemonReload name then
          modified // { action = "daemon-reload"; }
        else if hasSuffix ".mount" name then
          modified // { action = if name == "-.mount" || name == "nix.mount" then "reload" else "restart"; }
        else if hasSuffix ".socket" name then
          modified // { action = "unapplied"; }
        else if unitBool newInfo "Service" "X-ReloadIfChanged" false then
          modified // { action = "reload"; }
        else if
          !(unitBool newInfo "Service" "X-RestartIfChanged" true)
          || unitBool newInfo "Unit" "RefuseManualStop" false
          || unitBool newInfo "Unit" "X-OnlyManualStart" false
        then
          modified // { action = "stale"; }
        else if !(unitBool newInfo "Service" "X-StopIfChanged" true) || !(hasSuffix ".service" name) then
          modified // { action = "restart"; }
        else
          modified
          // {
            action = "stop-start";
            stops = [ name ] ++ liveSockets;
            starts = restartedSockets ++ optional (!socketActivated) name;
          };
    in
    if !(old.exists base) then
      base0
    else if dropinsRemoved || !(new.present base) then
      if unitBool oldInfo "Unit" "X-StopOnRemoval" true then
        base0 // { action = "removed"; stops = [ name ]; }
      else
        base0 // { action = "orphaned"; }
    else if hasSuffix ".target" name then
      base0
      // {
        action = "target";
        stops = optional (unitBool newInfo "Unit" "X-StopOnReconfiguration" false) name;
        starts = optional (
          !(elem name suspendTargets)
          && !(unitBool newInfo "Unit" "RefuseManualStart" false)
          && !(unitBool newInfo "Unit" "X-OnlyManualStart" false)
        ) name;
      }
    else if cmp.verdict == "restart" then
      changed
    else if cmp.verdict == "reload" then
      modified // { action = "reload"; }
    else
      modified;

  decideMounts =
    old: new:
    concatMap (
      mountpoint:
      let
        o = old.mounts.${mountpoint};
        n = new.mounts.${mountpoint} or null;
        automount = length (split "x-systemd\\.automount" o.options) > 1;
        pinned = mountpoint == "/" || mountpoint == "/nix";
        record = action: suffix: {
          name = "${escapePath mountpoint}.${suffix}";
          inherit action mountpoint;
        };
      in
      if n == null then
        [ (record "removed" (if automount then "automount" else "mount")) ]
      else if o.fsType != n.fsType || o.device != n.device then
        [ (record (if !pinned then "restart" else if o.options != n.options then "reload" else "stale") "mount") ]
      else
        optional (o.options != n.options) (record "reload" "mount")
    ) (attrNames old.mounts);

  # ---------------------------------------------------------------------------
  # Policy
  # ---------------------------------------------------------------------------

  defaultPolicy = {
    # Units that must not be interrupted by this deploy.
    protected = [ ];
    # Losing one of these mid switch can cut off the person doing the deploy.
    lifelines = [
      "sshd.service" "sshd.socket" "systemd-networkd.service" "NetworkManager.service"
      "dhcpcd.service" "network-setup.service" "tailscaled.service" "wireguard-*.service"
      "wg-quick-*.service" "firewall.service" "nftables.service"
    ];
    # Upper bound on interrupted units, null for no bound.
    maxInterruptions = null;
    # { rule, reason, unit ? "*" }
    waivers = [ ];
    # Treat units that might be running like units that are.
    failOnPossible = false;
    # Print old and new values in explanations.
    showValues = false;
    rules = { };
  };

  defaultRules = {
    protected-interrupted = "error";
    stranded = "error";
    switch-refused = "error";
    unmatched-pattern = "error";
    interruption-budget = "error";
    hidden-change = "error";
    protection-bypassed = "warn";
    lifeline-interrupted = "warn";
    socket-change-unapplied = "warn";
    reboot-required = "warn";
    orphaned = "warn";
    stale = "warn";
    unused-waiver = "warn";
    blind-spot = "info";
    systemd-reexec = "info";
  };

  checkPolicy =
    given:
    let
      unknown = what: allowed: attrs: map (n: "unknown ${what} ${n}") (filter (n: !(allowed ? ${n})) (attrNames attrs));
      policy = defaultPolicy // given;
      problems =
        unknown "policy option" defaultPolicy given
        ++ unknown "rule" defaultRules policy.rules
        ++ concatMap (
          r: optional (!(elem policy.rules.${r} [ "error" "warn" "info" "off" ])) "rule ${r} must be error, warn, info or off"
        ) (attrNames policy.rules)
        ++ concatMap (
          w:
          unknown "waiver field" { rule = 1; unit = 1; reason = 1; } w
          ++ optional (!(w ? rule) || !(defaultRules ? ${w.rule})) "waiver needs a known rule"
          ++ optional ((w.reason or "") == "") "waiver for ${w.rule or "?"} needs a reason"
        ) policy.waivers;
    in
    # A misspelled option in a gate is a gate that is off, so refuse to run.
    if problems != [ ] then
      throw "SwitchImpactPlanner: invalid policy: ${concatStringsSep "; " problems}"
    else
      policy // { rules = defaultRules // policy.rules; };

  # ---------------------------------------------------------------------------
  # Plan
  # ---------------------------------------------------------------------------

  interrupting = effect: elem effect [ "restart" "stop" "stranded" "on-demand" ];

  plan =
    { old, new, policy ? { }, activeUnits ? null }:
    let
      pol = checkPolicy policy;
      o = index (if activeUnits == null then old else withActiveUnits activeUnits old);
      n = index new;
      known = o.snapshot.active != null;

      # Without a list of active units, a target that boot does not reach
      # (kexec.target, rescue.target) is not up, and starting it here would drag
      # its units into the plan.
      running = filter (
        name: if hasSuffix ".target" name then elem (o.liveness name) [ "active" "likely" ] else o.liveness name != "inactive"
      ) o.names;
      decisions = genAttrs running (decide o n);
      decisionList = attrValues decisions;
      mountDecisions = decideMounts o n;
      mountsBy = action: map (m: m.name) (filter (m: m.action == action) mountDecisions);
      by = action: map (d: d.name) (filter (d: d.action == action) decisionList);

      # The five sets switch-to-configuration builds, including targets that its
      # own dry run leaves out of the printed lists.
      switchSets = {
        stop = unique (concatMap (d: d.stops) decisionList ++ mountsBy "removed");
        start = unique (concatMap (d: d.starts) decisionList);
        restart = unique (by "restart" ++ mountsBy "restart");
        reload = unique (by "reload" ++ mountsBy "reload");
        skip = unique (by "stale" ++ mountsBy "stale");
      };

      # What systemd adds on top. Stop jobs run against the old unit files,
      # restart jobs against the new ones.
      spread =
        stopEdgesOn: seeds:
        listToAttrs (
          map (x: { name = x.key; value = x; }) (genericClosure {
            startSet = map (key: { inherit key; via = null; on = null; }) seeds;
            operator =
              x:
              map (e: { key = e.dependent; inherit (e) via on; }) (
                filter (e: o.exists (o.baseOf e.dependent) && o.liveness e.dependent != "inactive") (stopEdgesOn.${x.key} or [ ])
              );
          })
        );
      stopped = spread o.stopEdgesOn switchSets.stop;
      restarted = spread n.stopEdgesOn (filter (u: !(stopped ? ${u})) switchSets.restart);
      removedUnits = toSet (by "removed");

      startRoots = switchSets.start ++ switchSets.restart ++ (if known then [ ] else n.bootRoots);
      started = n.pulledInBy startRoots;
      startedOnDemand = name: any (t: started ? ${t} || (o.exists t && o.liveness t != "inactive" && !(stopped ? ${t}) && n.present t)) (n.triggersOf name);

      effectOf =
        name:
        let
          d = decisions.${name};
          inStop = stopped ? ${name};
          inRestart = restarted ? ${name};
          link = if inStop then stopped.${name} else if inRestart then restarted.${name} else null;
          direct = link == null || link.via == null;
          guarded = !(unitBool (n.info name) "Service" "X-RestartIfChanged" true) || unitBool (n.info name) "Unit" "RefuseManualStop" false;
          effect =
            if removedUnits ? ${name} then
              "stop"
            else if inStop then
              if started ? ${name} then
                "restart"
              else if startedOnDemand name then
                "on-demand"
              else
                "stranded"
            else if inRestart then
              "restart"
            else if d.action == "none" && d.hidden != [ ] then
              "hidden"
            else
              d.action;
        in
        {
          inherit name effect;
          liveness = o.liveness name;
          because = if direct then null else { unit = link.on; inherit (link) via; };
          bypassed = !direct && guarded;
          changes = map (explainChange pol.showValues) d.changes;
          hiddenChanges = map (explainChange pol.showValues) d.hidden;
        };

      mountEffect = m: {
        inherit (m) name;
        effect = if m.action == "removed" then "stop" else m.action;
        liveness = if known then o.liveness m.name else "likely";
        because = null;
        bypassed = false;
        changes = [ { section = "fstab"; key = m.mountpoint; kind = "edited"; causes = [ ]; variables = [ ]; } ];
        hiddenChanges = [ ];
      };

      order = { stranded = 0; stop = 1; on-demand = 2; restart = 3; reload = 4; stale = 5; unapplied = 6; hidden = 7; orphaned = 8; daemon-reload = 9; };
      effects = builtins.sort (a: b: if a.effect == b.effect then a.name < b.name else order.${a.effect} < order.${b.effect}) (
        filter (e: e.effect != "none" && e.effect != "target") (map effectOf (filter (u: !(hasSuffix ".target" u)) running))
        ++ map mountEffect mountDecisions
      );
      interrupted = filter (e: interrupting e.effect) effects;
      counts = e: pol.failOnPossible || e.liveness != "possible";

      isJob = name: hasSuffix ".service" name && n.isOneshotJob name;
      pulledServices = filter (u: !(hasSuffix ".target" u) && started ? ${u} && n.present (n.baseOf u)) n.names;
      newlyStarted = filter (u: !(o.exists (o.baseOf u)) || (known && o.liveness u == "inactive" && !(isJob u))) pulledServices;
      # A oneshot without RemainAfterExit is never "active", so each switch
      # starts it again through the target that wants it.
      reruns = filter (u: isJob u && o.exists (o.baseOf u) && !(stopped ? ${u})) pulledServices;

      bootChanges =
        if o.snapshot.boot == null || n.snapshot.boot == null then
          [ ]
        else
          filter (k: o.snapshot.boot.${k} != n.snapshot.boot.${k}) [ "kernel" "initrd" "kernelParams" ];
      refusals =
        optional (o.snapshot.interface != n.snapshot.interface) "init interface goes from '${o.snapshot.interface}' to '${n.snapshot.interface}', the switch exits with code 100"
        ++ map (k: "inhibitor ${k} goes from ${o.snapshot.inhibitors.${k}} to ${n.snapshot.inhibitors.${k}}, the pre-switch check fails") (
          filter (k: o.snapshot.inhibitors.${k} != n.snapshot.inhibitors.${k}) (attrNames (intersectAttrs o.snapshot.inhibitors n.snapshot.inhibitors))
        );
      reexec = o.snapshot.systemd != n.snapshot.systemd || o.snapshot.systemConf != n.snapshot.systemConf;
      swapsRemoved = filter (d: !(elem d n.swaps)) o.swaps;

      # Which upstream change is behind most of the interruptions.
      causes =
        let
          pairs = concatMap (e: map (cause: { inherit cause; unit = e.name; }) (unique (concatMap (c: c.causes) e.changes))) interrupted;
          grouped = groupBy (p: p.cause) pairs;
          list = map (cause: { inherit cause; units = unique (map (p: p.unit) grouped.${cause}); }) (attrNames grouped);
        in
        builtins.sort (a: b: if length a.units == length b.units then a.cause < b.cause else length a.units > length b.units) list;

      raise = rule: unit: message: { inherit rule unit message; severity = pol.rules.${rule}; };
      raiseFor =
        rule: e: message:
        let
          f = raise rule e.name message;
        in
        # A unit that only might be running drops one severity level.
        if !(counts e) && f.severity != "off" then
          f // { severity = if f.severity == "error" then "warn" else "info"; message = "${message} (only if it is running at switch time)"; }
        else
          f;
      suffix = e: if e.because == null then "" else " because ${e.because.unit} goes down (${e.because.via}=)";
      verb = e: { restart = "restarts"; stop = "stops for good, it is gone from the new configuration"; stranded = "stops and nothing starts it again"; on-demand = "stops until its socket, timer or path fires"; }.${e.effect};
      withEffect = effect: filter (e: e.effect == effect) effects;
      countedInterruptions = filter counts interrupted;
      allNames = unique (o.names ++ n.names ++ map (m: m.name) mountDecisions);

      raw = concatLists [
        (map (raise "switch-refused" null) refusals)
        (map (e: raiseFor "protected-interrupted" e "protected unit ${verb e}${suffix e}") (filter (e: matchesAny pol.protected e.name) interrupted))
        (map (e: raiseFor "stranded" e "${verb e}${suffix e}") (withEffect "stranded"))
        (map (e: raiseFor "hidden-change" e "changed in ${concatStringsSep ", " (map (c: c.key) e.hiddenChanges)} after an inline ; or #, which the switch does not see, so the old version keeps running") (filter (e: e.hiddenChanges != [ ] && !(interrupting e.effect)) effects))
        (map (e: raiseFor "protection-bypassed" e "opts out of restarts but still ${verb e}${suffix e}") (filter (e: e.bypassed && interrupting e.effect) effects))
        (map (e: raiseFor "lifeline-interrupted" e "remote access path ${verb e}${suffix e}") (filter (e: matchesAny pol.lifelines e.name) interrupted))
        (map (e: raiseFor "socket-change-unapplied" e "socket definition changed, the switch leaves the old listener in place") (withEffect "unapplied"))
        (map (e: raiseFor "stale" e "changed but is not restarted, the old version keeps running") (withEffect "stale"))
        (map (e: raiseFor "orphaned" e "is gone from the new configuration but X-StopOnRemoval=false keeps it running") (withEffect "orphaned"))
        (optional (bootChanges != [ ]) (raise "reboot-required" null "${concatStringsSep ", " bootChanges} changed, not in effect until a reboot"))
        (optional reexec (raise "systemd-reexec" null "systemd or system.conf changed, PID 1 re-executes itself"))
        (optional (pol.maxInterruptions != null && length countedInterruptions > pol.maxInterruptions) (
          raise "interruption-budget" null "${toString (length countedInterruptions)} units are interrupted, the budget is ${toString pol.maxInterruptions}"
        ))
        (map (p: raise "unmatched-pattern" null "protected pattern ${p} matches no unit in either configuration") (filter (p: !(any (globMatches p) allNames)) pol.protected))
        (optional (o.snapshot.coverage == "declared" && o.snapshot.systemd != n.snapshot.systemd) (
          raise "blind-spot" null "the systemd package changed, units it ships may restart and are not listed here"
        ))
        (map (p: raise "blind-spot" null "systemd.packages entry changed: ${substring 44 (-1) p}, its units are not compared") (
          filter (p: !(elem p o.snapshot.packages)) n.snapshot.packages
        ))
        (optional (!known) (raise "blind-spot" null "no list of active units, running state is inferred from boot targets"))
      ];

      waiverHits = w: f: w.rule == f.rule && (f.unit == null || globMatches (w.unit or "*") f.unit);
      waived = filter (f: any (w: waiverHits w f) pol.waivers) raw;
      findings = filter (f: f.severity != "off") (
        filter (f: !(any (w: waiverHits w f) pol.waivers)) raw
        ++ map (w: raise "unused-waiver" (w.unit or null) "waiver for ${w.rule} matches nothing, remove it") (filter (w: !(any (waiverHits w) raw)) pol.waivers)
      );
      errors = filter (f: f.severity == "error") findings;

      result = {
        inherit schema effects causes findings waived switchSets newlyStarted reruns swapsRemoved bootChanges;
        from = o.snapshot.label;
        to = n.snapshot.label;
        coverage = n.snapshot.coverage;
        ok = errors == [ ];
        summary = {
          interrupted = length countedInterruptions;
          possiblyInterrupted = length interrupted - length (filter (e: e.liveness != "possible") interrupted);
          stranded = length (withEffect "stranded");
          reloaded = length (withEffect "reload");
          stale = length (withEffect "stale");
          errors = length errors;
          warnings = length (filter (f: f.severity == "warn") findings);
          reboot = bootChanges != [ ];
          refused = refusals != [ ];
        };
      };
      describe = f: "${if f.unit == null then "" else "${f.unit} "}${f.message} [${f.rule}]";
    in
    if old.coverage != new.coverage then
      throw "SwitchImpactPlanner: cannot compare a ${old.coverage} snapshot with a ${new.coverage} one, capture both sides the same way"
    else
      {
        inherit result;
        json = toJSON result;
        markdown = renderMarkdown result;
        # Lazy on purpose: reading the report never trips the gate.
        gate =
          if result.ok then
            true
          else
            throw "SwitchImpactPlanner: ${toString (length errors)} blocking finding(s)\n${concatStringsSep "\n" (map (f: "  - ${describe f}") errors)}";
      };

  renderMarkdown =
    r:
    let
      cell = replaceStrings [ "|" "\n" ] [ "\\|" " " ];
      # The JSON report always has the full list.
      shortList =
        max: xs:
        concatStringsSep ", " (if length xs <= max then xs else builtins.genList (elemAt xs) max ++ [ "and ${toString (length xs - max)} more" ]);
      why =
        e:
        let
          one =
            c:
            let
              label = if c.key == "" then "[${c.section}] section" else c.key;
              detail =
                if c.causes != [ ] then
                  ": ${shortList 3 c.causes}"
                else if c.variables != [ ] then
                  " ${c.kind}: ${concatStringsSep ", " c.variables}"
                else
                  " ${c.kind}";
            in
            label + detail;
        in
        if e.because != null then
          "follows ${e.because.unit} through ${e.because.via}="
        else if e.effect == "stop" || e.effect == "orphaned" then
          "not in the new configuration"
        else
          concatStringsSep "; " (map one (e.changes ++ e.hiddenChanges));
      row = e: "| `${cell e.name}` | ${e.effect} | ${e.liveness} | ${cell (why e)} |";
      section = title: body: if body == [ ] then [ ] else [ "" "### ${title}" "" ] ++ body;
      s = r.summary;
      headline =
        if s.refused then
          "The switch will be refused."
        else
          "${toString s.interrupted} interrupted, ${toString s.possiblyInterrupted} possibly running and hit, ${toString s.reloaded} reloaded, ${toString s.stale} left on the old version.${if s.reboot then " Reboot needed for the full change." else ""}";
    in
    concatStringsSep "\n" (
      [ "## Switch impact: ${if r.ok then "pass" else "blocked"}" "" headline ]
      ++ section "Findings" (map (f: "- **${f.severity}** ${if f.unit == null then "" else "`${f.unit}` "}${f.message} (`${f.rule}`)") (
        filter (f: f.severity == "error") r.findings ++ filter (f: f.severity != "error") r.findings
      ))
      ++ section "Units" (if r.effects == [ ] then [ ] else [ "| Unit | Effect | Running | Why |" "|---|---|---|---|" ] ++ map row r.effects)
      ++ section "Top causes" (map (c: "- ${c.cause}: ${toString (length c.units)} unit(s)") (builtins.genList (elemAt r.causes) (if length r.causes > 10 then 10 else length r.causes)))
      ++ section "Started" (map (u: "- `${u}`") r.newlyStarted)
      ++ section "Oneshots that run again" (map (u: "- `${u}`") r.reruns)
      ++ section "Swap turned off" (map (d: "- `${d}`") r.swapsRemoved)
    )
    + "\n";

  # ---------------------------------------------------------------------------
  # Fleet: group hosts into waves so that replicas do not go down together
  # ---------------------------------------------------------------------------

  planFleet =
    {
      hosts,
      policy ? { },
      concurrency ? { },
      maxHostsPerWave ? null,
    }:
    let
      badLimits = filter (p: !(builtins.isInt concurrency.${p}) || concurrency.${p} < 1) (attrNames concurrency);
      plans = mapAttrs (_: h: plan ({ inherit policy; } // h)) hosts;
      names = attrNames hosts;
      blocked = filter (h: !plans.${h}.result.ok) names;
      deployable = filter (h: plans.${h}.result.ok) names;
      # Patterns this host interrupts. A unit that only might be running still
      # counts: for quorum the safe answer is to assume it is.
      touched = genAttrs names (h: filter (p: any (e: interrupting e.effect && globMatches p e.name) plans.${h}.result.effects) (attrNames concurrency));
      fits =
        wave: host:
        (maxHostsPerWave == null || length wave < maxHostsPerWave)
        && all (p: length (filter (h: elem p touched.${h}) wave) < concurrency.${p}) touched.${host};
      place =
        waves: host:
        if waves == [ ] then
          [ [ host ] ]
        else if fits (head waves) host then
          [ (head waves ++ [ host ]) ] ++ tail waves
        else
          [ (head waves) ] ++ place (tail waves) host;
      # Most constrained hosts first keeps the number of waves down.
      ordered = builtins.sort (a: b: let la = length touched.${a}; lb = length touched.${b}; in if la == lb then a < b else la > lb) deployable;
      waves = map (builtins.sort (a: b: a < b)) (foldl' place [ ] ordered);
      result = {
        inherit schema waves blocked;
        ok = blocked == [ ];
        touched = removeAttrs touched blocked;
        hosts = mapAttrs (_: p: p.result.summary) plans;
      };
    in
    if badLimits != [ ] then
      throw "SwitchImpactPlanner: concurrency limits must be whole numbers of at least 1: ${concatStringsSep ", " badLimits}"
    else if maxHostsPerWave != null && maxHostsPerWave < 1 then
      throw "SwitchImpactPlanner: maxHostsPerWave must be at least 1"
    else
      {
        inherit result plans;
        json = toJSON result;
        gate = if blocked == [ ] then true else throw "SwitchImpactPlanner: blocked hosts: ${concatStringsSep ", " blocked}";
      };
in
{
  inherit
    plan planFleet
    snapshotOf readSnapshot readCapture parseCapture parseActiveUnits withActiveUnits module
    parseFile compareUnits escapePath
    defaultPolicy defaultRules
    ;
}
