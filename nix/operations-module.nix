# Reusable operational NixOS extensions for `services.fleetix-hub`:
# local bearer token generation, loopback socket proxy, failure logging,
# n8n publish webhook binding, harbor-db model source grants, isolated
# Wayland operator console, OMP quota ingest, MCP health probe, and
# HTTP readiness check.
{self}: {
  config,
  lib,
  pkgs,
  ...
}: let
  cfg = config.services.fleetix-hub;
  inherit
    (lib)
    mkEnableOption
    mkIf
    mkMerge
    mkOption
    optional
    optionalAttrs
    optionalString
    types
    ;

  system = pkgs.stdenv.hostPlatform.system;

  sqlLiteral = value: "'" + builtins.replaceStrings ["'"] ["''"] value + "'";

  mkRuntimeCredential = name: path: let
    pathStr = toString path;
    validName = builtins.isString name && builtins.match "[A-Za-z0-9._-]+" name != null;
    validPath =
      !(builtins.hasContext pathStr)
      && lib.hasPrefix "/" pathStr
      && pathStr != "/"
      && !lib.hasPrefix "${builtins.storeDir}/" pathStr
      && pathStr != builtins.storeDir;
  in
    assert lib.assertMsg validName "fleetix-hub: invalid credential name '${toString name}'";
    assert lib.assertMsg validPath "fleetix-hub: credential '${name}' path '${pathStr}' must be an absolute runtime path outside the Nix store"; "${name}:${pathStr}";

  # --- local bearer token generator ---------------------------------------
  lt = cfg.localTokens;
  tokenGenerator = pkgs.writeShellApplication {
    name = "fleetix-hub-tokens";
    runtimeInputs = [pkgs.acl pkgs.coreutils pkgs.openssl];
    text = ''
      set -eu
      tokens=${lib.escapeShellArg lt.tokenDir}
      clients=${lib.escapeShellArg lt.clientTokenDir}
      install -d -m 0700 -o root -g root "$tokens"
      install -d -m 0750 -o root -g ${lib.escapeShellArg lt.clientGroup} "$clients"
      ${lib.concatMapStrings (uid: ''
          # The lingering user manager retains its login-time groups across a
          # switch. Give the same client UID access even before the next login.
          setfacl -m u:${toString uid}:--x "$clients"
        '')
        lt.clientAclUids}

      ensure_token() {
        local file="$1" group="$2" mode="$3" tmp
        if [ ! -s "$file" ]; then
          tmp=$(mktemp "$file.XXXXXXXX")
          if ! openssl rand -hex 32 > "$tmp" || ! mv -fT -- "$tmp" "$file"; then
            rm -f -- "$tmp"
            return 1
          fi
        fi
        chown "root:$group" "$file"
        chmod "$mode" "$file"
      }

      ${optionalString (lt.privateTokens != []) ''
        for name in ${lib.escapeShellArgs lt.privateTokens}; do
          ensure_token "$tokens/$name" root 0600
        done
      ''}
      ${lib.concatMapStrings (name: ''
          if [ -e "$tokens/"${lib.escapeShellArg name} ]; then
            chown root:root "$tokens/"${lib.escapeShellArg name}
            chmod 0600 "$tokens/"${lib.escapeShellArg name}
            rm -f -- "$tokens/"${lib.escapeShellArg name}
          fi
        '')
        lt.retireTokens}
      ${lib.concatMapStrings (name: ''
          if [ -e "$tokens/"${lib.escapeShellArg name} ]; then
            chown root:root "$tokens/"${lib.escapeShellArg name}
            chmod 0600 "$tokens/"${lib.escapeShellArg name}
          fi
        '')
        lt.lockdownTokens}

      ${optionalString (lt.clientTokens != []) ''
        for name in ${lib.escapeShellArgs lt.clientTokens}; do
          if [ ! -e "$clients/$name" ] && [ -s "$tokens/$name" ]; then
            mv -T -- "$tokens/$name" "$clients/$name"
          fi
          ensure_token "$clients/$name" ${lib.escapeShellArg lt.clientGroup} 0640
          ${lib.concatMapStrings (uid: ''
            setfacl -m u:${toString uid}:r-- "$clients/$name"
          '')
          lt.clientAclUids}
          rm -f -- "$tokens/$name"
        done
      ''}

      ${lib.concatStringsSep "\n" (lib.mapAttrsToList (name: content: ''
          printf '%s' ${lib.escapeShellArg content} > "$tokens/"${lib.escapeShellArg name}
          chown root:root "$tokens/"${lib.escapeShellArg name}
          chmod 0600 "$tokens/"${lib.escapeShellArg name}
        '')
        lt.extraPrivateFiles)}
    '';
  };

  # --- failure logger -----------------------------------------------------
  fl = cfg.failureLogger;
  hubFailureLogger = {
    description = "Record a Fleetix Hub startup or runtime failure";
    unitConfig.StartLimitIntervalSec = 0;
    serviceConfig = {
      Type = "oneshot";
      ExecStart = ''
        ${lib.getExe' pkgs.util-linux "logger"} --priority daemon.err --tag ${lib.escapeShellArg fl.syslogTag} '{"event":"fleetix_hub_failed","unit":"''${MONITOR_UNIT}","result":"''${MONITOR_SERVICE_RESULT}","invocation_id":"''${MONITOR_INVOCATION_ID}","exit_status":"''${MONITOR_EXIT_STATUS}"}'
      '';
    };
  };

  # --- operator console ---------------------------------------------------
  oc = cfg.operatorConsole;
  consoleRuntime = "/run/${oc.user}-%i";
  openConsole = pkgs.writeShellApplication {
    name = "fleetix-hub-operator";
    runtimeInputs = [pkgs.acl pkgs.coreutils pkgs.util-linux config.systemd.package];
    text = ''
      [[ ''${WAYLAND_DISPLAY:-} =~ ^wayland-([0-9]+)$ ]] || {
        echo "Fleetix Hub requires a local Wayland session." >&2
        exit 1
      }
      display=''${BASH_REMATCH[1]}
      socket=/run/user/${toString oc.operatorUid}/wayland-$display
      [[ -S "$socket" && ! -L "$socket" && -O "$socket" ]]
      ${optionalString (oc.paperclipApiKeyFile != null) ''
        board=/run/user/${toString oc.operatorUid}/${oc.user}-$display.key
        exec 9>"$board.lock"
        flock -n 9
        trap 'rm -f -- "$board"' EXIT
        install -m 0400 ${lib.escapeShellArg (toString oc.paperclipApiKeyFile)} "$board"
        setfacl -m u:${oc.user}:r "$board"
      ''}
      setfacl -m u:${oc.user}:rw "$socket"
      systemctl --no-ask-password start "fleetix-hub-console@$display.service"
    '';
  };
  consoleEntry = pkgs.makeDesktopItem {
    name = "fleetix-hub-desktop";
    desktopName = "Fleetix Hub";
    comment = "Open the fleet operator console";
    icon = "fleetix-hub-desktop";
    exec = lib.getExe openConsole;
    terminal = false;
    categories = ["Utility" "Monitor"];
  };

  # --- model source grants ------------------------------------------------
  grantPsqlWithUrlFile = pkgs.writeShellScriptBin "fleetix-hub-grant-psql" ''
    set -euo pipefail
    DATABASE_URL="$(${pkgs.coreutils}/bin/cat -- ${lib.escapeShellArg (toString cfg.database.urlFile)})" || exit 78
    if [ -z "$DATABASE_URL" ]; then
      echo "fleetix-hub: database.urlFile is empty" >&2
      exit 78
    fi
    exec ${config.services.postgresql.package}/bin/psql "$DATABASE_URL" "$@"
  '';

  mkGrantOperation = grant: let
    principal = "principal_name = ${sqlLiteral grant.principalName}";
    scope = "host = ${sqlLiteral grant.host} AND unix_user = ${sqlLiteral grant.unixUser}";
    providerIds = "${sqlLiteral (builtins.toJSON grant.providers)}::jsonb";
    evidenceKinds = "${sqlLiteral (builtins.toJSON grant.evidence)}::jsonb";
    canClaimSql = lib.boolToString grant.canClaim;
    useUrlFile = cfg.database.urlFile != null;
    dbUrl = cfg.database.url;
    sqlArgs = [
      "-v"
      "ON_ERROR_STOP=1"
      "-1"
      "-c"
      "DELETE FROM model_source_grants WHERE ${principal} AND NOT (${scope});"
      "-c"
      ''
        INSERT INTO model_source_grants (id, principal_name, host, unix_user, provider_ids, evidence_kinds, can_claim_operations)
        VALUES (${sqlLiteral grant.id}::uuid, ${sqlLiteral grant.principalName}, ${sqlLiteral grant.host}, ${sqlLiteral grant.unixUser}, ${providerIds}, ${evidenceKinds}, ${canClaimSql})
        ON CONFLICT (principal_name, host, unix_user) DO UPDATE
        SET provider_ids = EXCLUDED.provider_ids,
            evidence_kinds = EXCLUDED.evidence_kinds,
            can_claim_operations = EXCLUDED.can_claim_operations;
      ''
    ];
  in {
    enable = true;
    kind = "database";
    lifecycle = "ensure";
    backend = "postgres";
    phase = "schema";
    safety = "automatic";
    dependsOn = ["default"];
    runner = {
      package =
        if useUrlFile
        then grantPsqlWithUrlFile
        else config.services.postgresql.package;
      executable =
        if useUrlFile
        then "bin/fleetix-hub-grant-psql"
        else "bin/psql";
      args = lib.optionals (!useUrlFile) [dbUrl] ++ sqlArgs;
      # Exit 2 only on confirmed drift, not on a psql connection/query failure.
      checkCommand = let
        query = ''
          SELECT count(*) = 1 AND count(*) FILTER (WHERE ${scope}
            AND provider_ids = ${providerIds} AND evidence_kinds = ${evidenceKinds}
            AND can_claim_operations = ${canClaimSql}) = 1
          FROM model_source_grants WHERE ${principal};
        '';
        psqlCmd =
          if useUrlFile
          then "${grantPsqlWithUrlFile}/bin/fleetix-hub-grant-psql"
          else "${config.services.postgresql.package}/bin/psql ${lib.escapeShellArg dbUrl}";
      in ''
        if ! matches=$(${psqlCmd} \
          -v ON_ERROR_STOP=1 -tAc ${lib.escapeShellArg query}); then
          exit 1
        fi
        if [ "$matches" = t ]; then
          exit 0
        fi
        exit 2
      '';
    };
  };

  lp = cfg.loopbackProxy;
  np = cfg.n8nPublish;
  oi = cfg.ompIngest;
  mh = cfg.mcpHealthCheck;
  rc = cfg.readinessCheck;
  sd = cfg.systemd;
in {
  options.services.fleetix-hub = {
    systemd = {
      stopIfChanged = mkOption {
        type = types.bool;
        default = true;
        description = "Systemd stopIfChanged setting for fleetix-hub.service.";
      };
      limitCoreZero = mkOption {
        type = types.bool;
        default = false;
        description = "Set LimitCORE=0 on fleetix-hub.service so loaded credentials never enter core dumps.";
      };
      extraReadWritePaths = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Additional ReadWritePaths granted to fleetix-hub.service.";
      };
      extraSupplementaryGroups = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Additional SupplementaryGroups granted to fleetix-hub.service.";
      };
      extraRequires = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Additional systemd Requires= units for fleetix-hub.service.";
      };
      extraWants = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Additional systemd Wants= units for fleetix-hub.service.";
      };
      extraAfter = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Additional systemd After= units for fleetix-hub.service.";
      };
      extraRestartTriggers = mkOption {
        type = types.listOf types.anything;
        default = [];
        description = "Additional restartTriggers for fleetix-hub.service.";
      };
    };

    n8nPublish = {
      url = mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "Loopback or internal n8n base URL used for active social publish workflows.";
      };
      platforms = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Active n8n publish platform names. When empty, no n8n publish environment or webhook credential is bound.";
      };
      webhookTokenFile = mkOption {
        type = types.nullOr types.path;
        default = null;
        description = "Runtime path to the n8n webhook bearer token file loaded as systemd credential `n8n-webhook-token`.";
      };
    };

    readinessCheck = {
      enable = mkEnableOption "HTTP ExecStartPost readiness check for fleetix-hub.service";
      url = mkOption {
        type = types.str;
        default = "${cfg.publicUrl}/openapi.json";
        defaultText = lib.literalExpression ''"''${config.services.fleetix-hub.publicUrl}/openapi.json"'';
        description = "HTTP URL polled with curl --head until the HTTP router responds.";
      };
      retries = mkOption {
        type = types.ints.positive;
        default = 20;
        description = "Number of curl retries during ExecStartPost.";
      };
      retryDelay = mkOption {
        type = types.ints.positive;
        default = 1;
        description = "Delay in seconds between readiness retries.";
      };
      maxTime = mkOption {
        type = types.ints.positive;
        default = 2;
        description = "Per-attempt curl timeout in seconds.";
      };
      retryMaxTime = mkOption {
        type = types.ints.positive;
        default = 30;
        description = "Maximum total seconds spent polling readiness.";
      };
    };

    failureLogger = {
      enable = mkEnableOption "structured journald failure logger units for fleetix-hub and its migrations";
      syslogTag = mkOption {
        type = types.str;
        default = "fleetix-hub-failure";
        description = "Syslog tag used by fleetix-hub-failed units.";
      };
    };

    localTokens = {
      enable = mkEnableOption "first-boot local bearer token generator service (fleetix-hub-tokens)";
      tokenDir = mkOption {
        type = types.str;
        default = "/var/lib/fleetix-hub/tokens";
        description = "Root-only directory storing private Hub bearer tokens.";
      };
      clientTokenDir = mkOption {
        type = types.str;
        default = "/var/lib/fleetix-hub-clients";
        description = "Group-readable directory storing non-operator client bearer tokens.";
      };
      clientGroup = mkOption {
        type = types.str;
        default = "fleetix-hub-client";
        description = "Unix group granted read access to clientTokenDir.";
      };
      clientAclUids = mkOption {
        type = types.listOf (types.either types.int types.str);
        default = [];
        description = "Numeric UIDs granted POSIX ACL read access to clientTokenDir and its token files.";
      };
      privateTokens = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Root-only 0600 bearer token names created under tokenDir.";
      };
      clientTokens = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Client 0640 bearer token names created under clientTokenDir (migrated if present in tokenDir).";
      };
      retireTokens = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Deprecated token names locked down and removed from tokenDir.";
      };
      lockdownTokens = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Inactive token names restricted to root:root 0600 if present in tokenDir.";
      };
      extraPrivateFiles = mkOption {
        type = types.attrsOf types.str;
        default = {};
        description = "Additional root:root 0600 files written into tokenDir.";
      };
      extraBeforeUnits = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Additional systemd units ordered after fleetix-hub-tokens.service.";
      };
      dependentUnits = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Systemd service names (without .service) that require, start after, and restart with fleetix-hub-tokens.";
      };
      generatorPackage = mkOption {
        type = types.package;
        readOnly = true;
        default = tokenGenerator;
        description = "Generated fleetix-hub-tokens package (for restartTriggers).";
      };
    };

    loopbackProxy = {
      enable = mkEnableOption "loopback systemd-socket-proxyd relay to fleetix-hub";
      listenAddress = mkOption {
        type = types.str;
        default = "127.0.0.1:8470";
        description = "Loopback socket ListenStream address.";
      };
      targetAddress = mkOption {
        type = types.str;
        default = cfg.bind;
        defaultText = lib.literalExpression "config.services.fleetix-hub.bind";
        description = "Upstream Hub address relayed by systemd-socket-proxyd.";
      };
    };

    modelSourceGrants = mkOption {
      type = types.attrsOf (types.submodule ({name, ...}: {
        options = {
          id = mkOption {
            type = types.str;
            description = "Stable UUID for the model_source_grants row.";
          };
          principalName = mkOption {
            type = types.str;
            default = name;
            description = "Principal name in model_source_grants.";
          };
          host = mkOption {
            type = types.str;
            default = config.networking.hostName;
            defaultText = lib.literalExpression "config.networking.hostName";
            description = "Authorized host name for this collector grant.";
          };
          unixUser = mkOption {
            type = types.str;
            description = "Authorized Unix user for this collector grant.";
          };
          providers = mkOption {
            type = types.listOf types.str;
            default = [];
            description = "Allowed provider IDs.";
          };
          evidence = mkOption {
            type = types.listOf types.str;
            default = [];
            description = "Allowed evidence kinds.";
          };
          canClaim = mkOption {
            type = types.bool;
            default = false;
            description = "Whether the principal may claim routing/operation work.";
          };
        };
      }));
      default = {};
      description = "Declarative harbor-db schema operations reconciling model_source_grants rows before Hub starts.";
    };

    operatorConsole = {
      enable = mkEnableOption "isolated Wayland fleetix-hub-console@ operator service";
      user = mkOption {
        type = types.str;
        default = "fleetix-console";
        description = "Dedicated system user running the isolated operator console.";
      };
      operatorUser = mkOption {
        type = types.str;
        description = "Local desktop operator username authorized via polkit to start fleetix-hub-console@<N>.service.";
      };
      operatorUid = mkOption {
        type = types.either types.int types.str;
        description = "Numeric UID of operatorUser for Wayland socket access.";
      };
      hubUrl = mkOption {
        type = types.str;
        default =
          if lp.enable
          then "http://${lp.listenAddress}"
          else cfg.publicUrl;
        defaultText = lib.literalExpression ''if config.services.fleetix-hub.loopbackProxy.enable then "http://''${config.services.fleetix-hub.loopbackProxy.listenAddress}" else config.services.fleetix-hub.publicUrl'';
        description = "Hub URL passed to the isolated console.";
      };
      tokenFile = mkOption {
        type = types.path;
        description = "Runtime path to the operator bearer token loaded as systemd credential `hub-token`.";
      };
      themeFile = mkOption {
        type = types.nullOr (types.either types.path types.str);
        default = null;
        description = "Optional theme JSON file path exposed via HUB_THEME_FILE.";
      };
      paperclipApiUrl = mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "Optional Paperclip API URL passed to the console.";
      };
      paperclipApiKeyFile = mkOption {
        type = types.nullOr (types.either types.path types.str);
        default = null;
        description = "Optional host path staged per-session into the console runtime directory.";
      };
      desktopPackage = mkOption {
        type = types.package;
        default = self.packages.${system}.fleetix-hub-desktop;
        defaultText = lib.literalExpression "fleetix-hub.packages.\${system}.fleetix-hub-desktop";
        description = "fleetix-hub-desktop package launched inside the console unit.";
      };
      bindsTo = mkOption {
        type = types.listOf types.str;
        default = optional lp.enable "fleetix-hub-loopback.socket";
        description = "Units bound by fleetix-hub-console@.";
      };
      extraAfter = mkOption {
        type = types.listOf types.str;
        default = optional lp.enable "fleetix-hub-loopback.socket";
        description = "Additional After= units for fleetix-hub-console@.";
      };
      launcherPackage = mkOption {
        type = types.package;
        readOnly = true;
        default = openConsole;
        description = "Launcher script package opening fleetix-hub-console@.";
      };
      desktopEntryPackage = mkOption {
        type = types.package;
        readOnly = true;
        default = consoleEntry;
        description = "Desktop item package launching the isolated operator console.";
      };
    };

    ompIngest = {
      enable = mkEnableOption "isolated passive OMP quota snapshot ingestion service and path watcher";
      group = mkOption {
        type = types.str;
        default = "fleetix-hub-omp";
        description = "Group allowed read access to the OMP snapshot directory.";
      };
      snapshotDir = mkOption {
        type = types.str;
        default = "/run/fleetix-hub-omp";
        description = "Directory containing the atomic OMP quota snapshot.";
      };
      snapshotFile = mkOption {
        type = types.str;
        default = "${oi.snapshotDir}/usage.json";
        defaultText = lib.literalExpression ''"''${config.services.fleetix-hub.ompIngest.snapshotDir}/usage.json"'';
        description = "Path to the sanitized OMP quota snapshot JSON.";
      };
      snapshotOwner = mkOption {
        type = types.str;
        description = "Local Unix user producing the snapshot file.";
      };
      hubUrl = mkOption {
        type = types.str;
        default =
          if lp.enable
          then "http://${lp.listenAddress}"
          else cfg.publicUrl;
        description = "Hub URL used by hubctl during snapshot ingestion.";
      };
      tokenFile = mkOption {
        type = types.path;
        description = "Runtime path to the collector bearer token loaded as systemd credential `hub-token`.";
      };
      host = mkOption {
        type = types.str;
        default = config.networking.hostName;
        defaultText = lib.literalExpression "config.networking.hostName";
        description = "Host label recorded with ingested OMP quota snapshots.";
      };
      user = mkOption {
        type = types.str;
        description = "User label recorded with ingested OMP quota snapshots.";
      };
      hubctlPackage = mkOption {
        type = types.package;
        default = self.packages.${system}.hubctl;
        defaultText = lib.literalExpression "fleetix-hub.packages.\${system}.hubctl";
        description = "hubctl package used to submit OMP snapshots.";
      };
      requisite = mkOption {
        type = types.listOf types.str;
        default =
          ["fleetix-hub.service"]
          ++ optional lt.enable "fleetix-hub-tokens.service"
          ++ optional lp.enable "fleetix-hub-loopback.socket";
        description = "Systemd Requisite= units for fleetix-hub-omp-ingest.";
      };
      after = mkOption {
        type = types.listOf types.str;
        default =
          ["systemd-tmpfiles-setup.service" "fleetix-hub.service"]
          ++ optional lt.enable "fleetix-hub-tokens.service"
          ++ optional lp.enable "fleetix-hub-loopback.socket";
        description = "Systemd After= units for fleetix-hub-omp-ingest.";
      };
    };

    mcpHealthCheck = {
      enable = mkEnableOption "periodic MCP startup and agent authentication probe";
      user = mkOption {
        type = types.str;
        description = "Local user running the user-session MCP check.";
      };
      uid = mkOption {
        type = types.either types.int types.str;
        description = "Numeric UID of user for XDG_RUNTIME_DIR and user@<uid>.service.";
      };
      command = mkOption {
        type = types.str;
        description = "MCP server command exercised by `check-mcp`.";
      };
      args = mkOption {
        type = types.listOf types.str;
        default = [];
        description = "Arguments passed to the MCP server command.";
      };
      onUnitInactiveSec = mkOption {
        type = types.str;
        default = "1min";
        description = "Timer interval between MCP health probes.";
      };
      accuracySec = mkOption {
        type = types.str;
        default = "5s";
        description = "Timer AccuracySec for the MCP health probe.";
      };
      runtimeMaxSec = mkOption {
        type = types.str;
        default = "15s";
        description = "RuntimeMaxSec cap on the transient user-session check unit.";
      };
    };
  };

  config = mkIf cfg.enable (mkMerge [
    # Core systemd extensions on fleetix-hub.service
    {
      assertions = [
        {
          assertion = np.platforms == [] || (np.url != null && np.webhookTokenFile != null);
          message = "fleetix-hub: n8nPublish.platforms requires both n8nPublish.url and n8nPublish.webhookTokenFile.";
        }
        {
          assertion = !lp.enable || (lp.listenAddress != lp.targetAddress && lp.listenAddress != cfg.bind);
          message = "fleetix-hub: loopbackProxy.listenAddress (${lp.listenAddress}) must differ from both loopbackProxy.targetAddress (${lp.targetAddress}) and services.fleetix-hub.bind (${cfg.bind}).";
        }
      ];

      services.fleetix-hub.environment = optionalAttrs (np.platforms != []) {
        N8N_PUBLISH_URL = np.url;
        N8N_PUBLISH_PLATFORMS = lib.concatStringsSep "," np.platforms;
        N8N_WEBHOOK_TOKEN_FILE = "%d/n8n-webhook-token";
      };

      systemd.services.fleetix-hub = {
        inherit (sd) stopIfChanged;
        requires = sd.extraRequires ++ optional lt.enable "fleetix-hub-tokens.service";
        wants = sd.extraWants;
        after = sd.extraAfter ++ optional lt.enable "fleetix-hub-tokens.service";
        restartTriggers = sd.extraRestartTriggers ++ optional lt.enable tokenGenerator;
        serviceConfig =
          optionalAttrs sd.limitCoreZero {LimitCORE = 0;}
          // optionalAttrs (sd.extraReadWritePaths != []) {ReadWritePaths = sd.extraReadWritePaths;}
          // optionalAttrs (sd.extraSupplementaryGroups != []) {SupplementaryGroups = sd.extraSupplementaryGroups;}
          // optionalAttrs (np.platforms != []) {
            LoadCredential = [(mkRuntimeCredential "n8n-webhook-token" np.webhookTokenFile)];
          }
          // optionalAttrs rc.enable {
            ExecStartPost = "${lib.getExe pkgs.curl} --silent --show-error --fail --head --output /dev/null --noproxy '*' --retry-connrefused --retry ${toString rc.retries} --retry-delay ${toString rc.retryDelay} --max-time ${toString rc.maxTime} --retry-max-time ${toString rc.retryMaxTime} ${lib.escapeShellArg rc.url}";
          };
      };
    }

    (mkIf lt.enable {
      users.groups.${lt.clientGroup} = {};
      systemd.tmpfiles.rules = [
        "d ${lt.tokenDir} 0700 root root -"
        "d ${lt.clientTokenDir} 0750 root ${lt.clientGroup} -"
      ];
      systemd.services =
        {
          fleetix-hub-tokens = {
            description = "Generate Fleetix Hub bearer tokens on first use";
            wantedBy = ["multi-user.target"];
            stopIfChanged = false;
            before = ["fleetix-hub.service"] ++ lt.extraBeforeUnits;
            after = ["systemd-tmpfiles-setup.service"];
            restartTriggers = [tokenGenerator];
            serviceConfig = {
              Type = "oneshot";
              RemainAfterExit = true;
              UMask = "0077";
              ExecStart = "${tokenGenerator}/bin/fleetix-hub-tokens";
            };
          };
        }
        // lib.genAttrs lt.dependentUnits (_: {
          requires = ["fleetix-hub-tokens.service"];
          after = ["fleetix-hub-tokens.service"];
          restartTriggers = [tokenGenerator];
        });
    })

    (mkIf lp.enable {
      systemd.sockets.fleetix-hub-loopback = {
        partOf = ["fleetix-hub.service"];
        after = ["fleetix-hub.service"];
        wantedBy = ["fleetix-hub.service"];
        unitConfig.DefaultDependencies = false;
        conflicts = ["shutdown.target"];
        before = ["shutdown.target"];
        listenStreams = [lp.listenAddress];
      };
      systemd.services.fleetix-hub-loopback = {
        requisite = ["fleetix-hub.service"];
        partOf = ["fleetix-hub.service"];
        requires = ["fleetix-hub-loopback.socket"];
        after = ["fleetix-hub.service" "fleetix-hub-loopback.socket"];
        serviceConfig = {
          ExecStart = "${config.systemd.package}/lib/systemd/systemd-socket-proxyd ${lp.targetAddress}";
          DynamicUser = true;
          NoNewPrivileges = true;
        };
      };
    })

    (mkIf fl.enable {
      systemd.services = {
        fleetix-hub.onFailure = ["fleetix-hub-failed.service"];
        fleetix-hub-failed = hubFailureLogger;
        "fleetix-hub-failed@" = hubFailureLogger;
        harbor-db-fleetix-hub = mkIf cfg.migrations.enable {
          onFailure = ["fleetix-hub-failed@%n.service"];
          unitConfig.StartLimitIntervalSec = 0;
        };
        harbor-db-fleetix-hub-check = mkIf cfg.migrations.enable {
          onFailure = ["fleetix-hub-failed@%n.service"];
        };
      };
    })

    (mkIf (cfg.modelSourceGrants != {}) {
      services.harbor-db.projects.fleetix-hub.operations =
        lib.mapAttrs (_: mkGrantOperation) cfg.modelSourceGrants;
    })

    (mkIf oc.enable {
      users.groups.${oc.user} = {};
      users.users.${oc.user} = {
        isSystemUser = true;
        group = oc.user;
      };
      security.polkit.extraConfig = ''
        polkit.addRule(function(action, subject) {
          if (action.id == "org.freedesktop.systemd1.manage-units" &&
              /^fleetix-hub-console@.*\.service$/.test(action.lookup("unit"))) {
            if (subject.user == ${builtins.toJSON oc.operatorUser} && subject.local && subject.active &&
                action.lookup("verb") == "start" &&
                /^fleetix-hub-console@[0-9]+\.service$/.test(action.lookup("unit"))) {
              return polkit.Result.YES;
            }
            return polkit.Result.NO;
          }
        });
      '';
      systemd.services."fleetix-hub-console@" = {
        description = "Fleetix Hub operator console on wayland-%i";
        requisite = ["fleetix-hub.service"];
        inherit (oc) bindsTo;
        after = ["fleetix-hub.service"] ++ oc.extraAfter;
        restartIfChanged = false;
        environment =
          {
            HOME = consoleRuntime;
            XDG_RUNTIME_DIR = consoleRuntime;
            GDK_BACKEND = "wayland";
            WAYLAND_DISPLAY = "wayland-0";
            HUB_URL = oc.hubUrl;
          }
          // optionalAttrs (oc.themeFile != null) {
            HUB_THEME_FILE = toString oc.themeFile;
          }
          // optionalAttrs (oc.paperclipApiUrl != null) {
            PAPERCLIP_API_URL = oc.paperclipApiUrl;
          }
          // optionalAttrs (oc.paperclipApiKeyFile != null) {
            PAPERCLIP_API_KEY_FILE = "${consoleRuntime}/board-key";
          };
        serviceConfig = {
          Type = "exec";
          User = oc.user;
          RuntimeDirectory = "${oc.user}-%i";
          RuntimeDirectoryMode = "0700";
          UMask = "0077";
          LoadCredential = [(mkRuntimeCredential "hub-token" oc.tokenFile)];
          BindReadOnlyPaths =
            ["/run/user/${toString oc.operatorUid}/wayland-%i:${consoleRuntime}/wayland-0"]
            ++ optional (oc.paperclipApiKeyFile != null) "/run/user/${toString oc.operatorUid}/${oc.user}-%i.key:${consoleRuntime}/board-key";
          ProtectHome = "tmpfs";
          ProtectSystem = "strict";
          PrivateTmp = true;
          NoNewPrivileges = true;
          LimitCORE = 0;
          ExecStart = "${pkgs.dbus}/bin/dbus-run-session --dbus-daemon=${pkgs.dbus}/bin/dbus-daemon -- ${pkgs.writeShellScript "fleetix-hub-console" ''
            set -eu
            HUB_TOKEN=$(<"$CREDENTIALS_DIRECTORY/hub-token")
            : "''${HUB_TOKEN:?empty Hub console credential}"
            export HUB_TOKEN
            exec ${oc.desktopPackage}/bin/fleetix-hub-desktop
          ''}";
        };
      };
    })

    (mkIf oi.enable {
      users.groups.${oi.group} = {};
      systemd.tmpfiles.rules = [
        "d ${oi.snapshotDir} 2750 ${oi.snapshotOwner} ${oi.group} -"
      ];
      systemd.services.fleetix-hub-omp-ingest = {
        description = "Ingest sanitized OMP OpenAI Codex quota snapshot into Fleetix Hub";
        inherit (oi) requisite;
        inherit (oi) after;
        unitConfig.ConditionPathExists = oi.snapshotFile;
        serviceConfig = {
          Type = "oneshot";
          DynamicUser = true;
          SupplementaryGroups = [oi.group];
          LoadCredential = [(mkRuntimeCredential "hub-token" oi.tokenFile)];
          ExecStart = "${oi.hubctlPackage}/bin/hubctl --url ${lib.escapeShellArg oi.hubUrl} --token-file %d/hub-token providers ingest-omp --snapshot-file ${lib.escapeShellArg oi.snapshotFile} --host ${lib.escapeShellArg oi.host} --user ${lib.escapeShellArg oi.user}";
          ProtectHome = true;
          ProtectSystem = "strict";
          InaccessiblePaths = ["/home" "/run/agenix"];
          NoNewPrivileges = true;
          PrivateDevices = true;
          PrivateTmp = true;
          RestrictAddressFamilies = ["AF_INET" "AF_INET6"];
          LimitCORE = 0;
          TimeoutStartSec = "30s";
        };
      };
      systemd.paths.fleetix-hub-omp-ingest = {
        wantedBy = ["paths.target"];
        pathConfig.PathChanged = oi.snapshotFile;
      };
    })

    (mkIf mh.enable {
      systemd.services.fleetix-hub-mcp-health = let
        marker = "%t/fleetix-hub-mcp-health/ok";
      in {
        description = "Check Fleetix Hub MCP startup and agent authentication";
        wantedBy = ["multi-user.target"];
        wants = ["user@${toString mh.uid}.service"];
        after = ["fleetix-hub.service" "user@${toString mh.uid}.service"];
        environment.XDG_RUNTIME_DIR = "/run/user/${toString mh.uid}";
        serviceConfig = {
          Type = "oneshot";
          User = mh.user;
          TimeoutStartSec = "20s";
          NoNewPrivileges = true;
          RuntimeDirectory = "fleetix-hub-mcp-health";
          RuntimeDirectoryPreserve = "yes";
          ExecStartPost = "${pkgs.coreutils}/bin/touch ${marker}";
          ExecStopPost = ''${pkgs.bash}/bin/bash -c 'test "$SERVICE_RESULT" = success || exec ${pkgs.coreutils}/bin/rm -f ${marker}' '';
          ExecStart = lib.escapeShellArgs ([
              "${config.systemd.package}/bin/systemd-run"
              "--user"
              "--wait"
              "--collect"
              "--quiet"
              "--pipe"
              "--setenv=RUST_LOG=warn"
              "--property=RuntimeMaxSec=${mh.runtimeMaxSec}"
              "--property=LimitCORE=0"
              cfg.executable
              "check-mcp"
              mh.command
            ]
            ++ mh.args);
        };
      };
      systemd.timers.fleetix-hub-mcp-health = {
        wantedBy = ["timers.target"];
        timerConfig = {
          OnUnitInactiveSec = mh.onUnitInactiveSec;
          AccuracySec = mh.accuracySec;
        };
      };
    })
  ]);
}
