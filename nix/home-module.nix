{self}: args @ {
  config,
  lib,
  options,
  pkgs,
  ...
}: let
  cfg = config.programs.fleetixHub;
  inputs = args.inputs or (config._module.args.inputs or {});
  packages = self.packages.${pkgs.stdenv.hostPlatform.system};
  inherit (lib) mkEnableOption mkOption types;
  inherit (import (pkgs.path + "/nixos/lib/utils.nix") {inherit config lib pkgs;}) escapeSystemdExecArgs;
  # Token precedence: an explicit HUB_TOKEN wins and an empty one is refused
  # (never upgraded), then an explicit $HUB_TOKEN_FILE, then this user's tokenFile.
  tokenRun = ''
    if [ -n "''${HUB_TOKEN+set}" ]; then
      [ -n "$HUB_TOKEN" ] || { echo "HUB_TOKEN is set but empty" >&2; exit 1; }
    else
      default_token_file=${lib.escapeShellArg cfg.tokenFile}
      HUB_TOKEN=$(<"''${HUB_TOKEN_FILE:-$default_token_file}") || exit 1
      [ -n "$HUB_TOKEN" ] || { echo "the hub token file is empty" >&2; exit 1; }
      export HUB_TOKEN
    fi
  '';
  wrap = name: package: extra:
    pkgs.symlinkJoin {
      name = "${name}-configured";
      paths = [package];
      nativeBuildInputs = [pkgs.makeWrapper];
      postBuild = ''
        wrapProgram "$out/bin/${name}" \
          --set-default HUB_URL ${lib.escapeShellArg cfg.url} \
          --run ${lib.escapeShellArg tokenRun} \
          ${extra}
      '';
    };
  # hubctl resolves HUB_TOKEN / HUB_TOKEN_FILE after Clap dispatch so offline
  # subcommands (such as `providers sanitize-omp`) never touch the token file.
  hubctl = pkgs.symlinkJoin {
    name = "hubctl-configured";
    paths = [packages.hubctl];
    nativeBuildInputs = [pkgs.makeWrapper];
    postBuild = ''
      wrapProgram "$out/bin/hubctl" \
        --set-default HUB_URL ${lib.escapeShellArg cfg.url} \
        --set-default HUB_TOKEN_FILE ${lib.escapeShellArg cfg.tokenFile} \
        ${lib.optionalString localProxy ''
        --set-default HUB_PROXY_URL ${lib.escapeShellArg "http://${proxyCfg.bind}"} \
        --set-default HUB_PROXY_MANAGEMENT_KEY_FILE ${lib.escapeShellArg "${proxyCfg.stateDir}/management-key"}
      ''}
    '';
  };
  desktop = wrap "fleetix-hub-desktop" packages.fleetix-hub-desktop (
    "--set-default HUB_PERSONAL_CALENDAR "
    + (
      if cfg.calendar.enable
      then "1"
      else "0"
    )
  );
  tray = wrap "fleetix-hub-tray" packages.fleetix-hub-tray "--set HUB_DESKTOP_COMMAND ${lib.escapeShellArg "${desktop}/bin/fleetix-hub-desktop"}";
  hasProxy = packages ? fleetix-agent-proxy;
  proxyPkg = proxyCfg.package;
  provenanceOauthPkg =
    if cfg.provenanceOauthPackage != null
    then cfg.provenanceOauthPackage
    else if inputs ? nix-provenance
    then inputs.nix-provenance.packages.${pkgs.stdenv.hostPlatform.system}.provenance-oauth or null
    else null;
  opencodePkg =
    if cfg.opencodePackage != null
    then cfg.opencodePackage
    else config.programs.opencode.package or null;
  proxyPathPackages =
    lib.optional (provenanceOauthPkg != null) provenanceOauthPkg
    ++ lib.optional (opencodePkg != null) opencodePkg;
  proxy = lib.optionalAttrs hasProxy {
    wrapped = wrap "fleetix-agent-proxy" proxyPkg (
      lib.optionalString (proxyPathPackages != [])
      "--prefix PATH : ${lib.escapeShellArg (lib.makeBinPath proxyPathPackages)}"
    );
  };
  opencodeOpenaiPluginPackage = ../apps/proxy/opencode-openai-plugin;
  proxyCfg = cfg.agentProxy;
  effectiveAccountDefaultsFile =
    if proxyCfg.accountDefaultsFile != null
    then proxyCfg.accountDefaultsFile
    else if proxyCfg.accountDefaults != {}
    then
      pkgs.writeText "fleetix-agent-proxy-account-defaults.json" (builtins.toJSON {
        version = 1;
        accounts = lib.mapAttrs (_: entry:
          lib.filterAttrs (_: value: value != null) {
            inherit (entry) plan;
            tier_multiplier = entry.tierMultiplier;
          })
        proxyCfg.accountDefaults;
      })
    else null;
  activeHour = types.nullOr (types.ints.between 0 23);
  rollingScope = types.enum ["default" "gemini" "gemini-argon" "3p"];
  setting = type: default: description: lib.mkOption {inherit type default description;};
  routingConfigFile =
    if proxyCfg.routingPolicy == null && proxyCfg.rollingStarter == null
    then null
    else
      pkgs.writeText "fleetix-agent-proxy-routing.json" (builtins.toJSON (
        {version = 1;}
        // lib.optionalAttrs (proxyCfg.routingPolicy != null) {
          routing_policy = with proxyCfg.routingPolicy;
            {
              inherit strategy;
              api_key_order = apiKeyOrder;
              session_affinity_secs = sessionAffinitySecs;
              preferred_account_id = preferredAccountId;
              failover_cooldown_secs = failoverCooldownSecs;
              switch_on_server_error = switchOnServerError;
              near_reset_wait_secs = nearResetWaitSecs;
              first_byte_timeout_secs = firstByteTimeoutSecs;
            }
            // lib.optionalAttrs (weeklyForecastRescue != null) {
              weekly_forecast_rescue = with weeklyForecastRescue; {
                inherit enabled;
                enter_pressure = enterPressure;
                exit_pressure = exitPressure;
                min_coverage_secs = minCoverageSecs;
                snapshot_ttl_secs = snapshotTtlSecs;
              };
            };
        }
        // lib.optionalAttrs (proxyCfg.rollingStarter != null) {
          rolling_starter = with proxyCfg.rollingStarter; {
            inherit enabled mode lanes scopes;
            provider_id = providerId;
            model_id = modelId;
            stagger_mins = staggerMins;
            active_hours_start = activeHoursStart;
            active_hours_end = activeHoursEnd;
            scope_models = scopeModels;
            opportunistic_grace_mins = opportunisticGraceMins;
            failure_backoff_mins = failureBackoffMins;
            touch_higher_tiers = touchHigherTiers;
            max_live_touch_body_bytes = maxLiveTouchBodyBytes;
          };
        }
      ));
  workerCfg = proxyCfg.workerListener;
  googleWorkerCfg = proxyCfg.googleWorkerListener;
  paperclipSocket = "%t/fleetix-agent-proxy/paperclip-omp.sock";
  # The socket's leading %t is the only intentional systemd specifier.
  escapeSocketArg = socket: let
    escaped = escapeSystemdExecArgs [socket];
  in
    if lib.hasPrefix ''"%%t/'' escaped
    then ''"%t/${lib.removePrefix ''"%%t/'' escaped}''
    else escaped;
  workerSocketArg = escapeSocketArg workerCfg.unixSocket;
  googleWorkerSocketArg = escapeSocketArg googleWorkerCfg.unixSocket;
  isCanonicalSocketPath = socket: let
    parts = lib.splitString "/" socket;
    tail = builtins.tail parts;
  in
    tail != [] && lib.all (part: part != "" && part != "." && part != "..") tail;
  userUid =
    if (args ? osConfig) && (args.osConfig.users.users.${config.home.username}.uid or null) != null
    then toString args.osConfig.users.users.${config.home.username}.uid
    else null;
  resolveSocketPath = socket:
    if userUid != null && lib.hasPrefix "%t/" socket
    then "/run/user/${userUid}/${lib.removePrefix "%t/" socket}"
    else socket;
  mixedRuntimePrefix = a: b:
    (lib.hasPrefix "%t/" a && lib.hasPrefix "/run/user/" b)
    || (lib.hasPrefix "/run/user/" a && lib.hasPrefix "%t/" b);
  workerSocketsCollide = a: b:
    if userUid != null
    then resolveSocketPath a == resolveSocketPath b
    else a == b || mixedRuntimePrefix a b;
  localProxy = cfg.enable && proxyCfg.enable && hasProxy;
  collectorCfg = cfg.collector;
  ompTracker = cfg.ompTracker;
  ompSnapshot = pkgs.writeShellScript "fleetix-hub-omp-snapshot" ''
    set -euo pipefail
    snapshot=${lib.escapeShellArg ompTracker.snapshotFile}
    ${pkgs.coreutils}/bin/mkdir -p -- ${lib.escapeShellArg (builtins.dirOf ompTracker.snapshotFile)}
    tmp=$(${pkgs.coreutils}/bin/mktemp -- "$snapshot.XXXXXXXX")
    trap '${pkgs.coreutils}/bin/rm -f -- "$tmp"' EXIT
    ${lib.getExe' ompTracker.package "omp"} usage --provider openai-codex --json --no-extensions 2>/dev/null \
      | ${packages.hubctl}/bin/hubctl providers sanitize-omp >"$tmp"
    [ -s "$tmp" ] || exit 1
    ${pkgs.coreutils}/bin/chmod ${lib.escapeShellArg ompTracker.snapshotMode} -- "$tmp"
    ${pkgs.coreutils}/bin/mv -fT -- "$tmp" "$snapshot"
  '';
  hasDeclarativeT3UsageSources =
    (options.programs ? t3code) && (options.programs.t3code ? usageLimitSources);
  t3codeEnabled = config.programs.t3code.enable or false;
  useDeclarativeT3Registration =
    hasDeclarativeT3UsageSources && t3codeEnabled && proxyCfg.registerT3Code;
  t3codeHome =
    if proxyCfg.t3codeHome != null
    then proxyCfg.t3codeHome
    else "${config.xdg.dataHome}/t3code-native";
  bridge = cfg.mail.protonBridge;
  useHydroxide = bridge.provider == "hydroxide";
  bridgePackage =
    if useHydroxide
    then pkgs.hydroxide
    else pkgs.protonmail-bridge;
  enabledEntries = lib.filterAttrs (_: entry: entry.enable);
  exports = enabledEntries cfg.mail.exportWatchers;
  localSyncs = enabledEntries cfg.mail.localBridgeSync;
  loopback = types.enum ["127.0.0.1" "::1" "localhost"];
  stringOption = description:
    mkOption {
      type = types.str;
      inherit description;
    };
  providerOption = default:
    mkOption {
      type = types.enum ["gmail" "protonmail" "tutanota" "imap" "export_dir"];
      inherit default;
      description = "Provider label when creating a client-push mail account.";
    };
  intervalOption = mkOption {
    type = types.str;
    default = "5m";
    description = "Systemd timer interval.";
  };
  clientJobs = prefix: entries: lib.mapAttrs' (name: lib.nameValuePair "fleetix-hub-mail-${prefix}-${name}") entries;
  jobService = description: condition: path: after: command: {
    Unit = {
      Description = description;
      ${condition} = lib.replaceStrings ["%"] ["%%"] path;
      After = after;
    };
    Service = {
      Type = "oneshot";
      ExecStart = escapeSystemdExecArgs (["${hubctl}/bin/hubctl" "mail"] ++ command);
      UMask = "0077";
    };
  };
  jobTimer = entry: {
    Timer = {
      OnStartupSec = "1m";
      OnUnitActiveSec = entry.interval;
    };
    Install.WantedBy = ["timers.target"];
  };
  jobPath = entry: {
    Unit.Description = "Watch Fleetix Hub mail export directory";
    Path.PathChanged = lib.replaceStrings ["%"] ["%%"] entry.path;
    Install.WantedBy = ["default.target"];
  };
in {
  options.programs.fleetixHub = {
    enable = lib.mkEnableOption "Fleetix Hub desktop integration";
    url = lib.mkOption {
      type = lib.types.str;
      description = "Fleetix Hub API URL.";
    };
    tokenFile = lib.mkOption {
      type = lib.types.str;
      description = "Runtime path to the Fleetix Hub bearer token.";
    };
    provenanceOauthPackage = mkOption {
      type = types.nullOr types.package;
      default = null;
      description = "Optional OAuth helper for the local agent proxy; defaults to the nix-provenance input when available.";
    };
    opencodePackage = mkOption {
      type = types.nullOr types.package;
      default = null;
      description = "Optional OpenCode CLI package added to fleetix-agent-proxy's PATH for local discovery; defaults to programs.opencode.package when set.";
    };
    calendar.enable = mkEnableOption "the personal schedule in Fleetix Hub Desktop (the wrapped hubctl also provides calendar commands)";
    mail = {
      enable = mkEnableOption "Fleetix Hub desktop mail integrations";
      protonBridge = {
        enable = mkEnableOption "a local Proton Mail bridge";
        provider = mkOption {
          type = types.enum ["hydroxide" "protonmail-bridge"];
          default = "hydroxide";
          description = "Bridge implementation. The official Proton bridge manages its own bind and ports.";
        };
        listenHost = mkOption {
          type = loopback;
          default = "127.0.0.1";
          description = "Loopback address for Hydroxide.";
        };
        imapPort = mkOption {
          type = types.port;
          default = 1143;
          description = "Hydroxide IMAP port.";
        };
        smtpPort = mkOption {
          type = types.port;
          default = 1025;
          description = "Hydroxide SMTP port.";
        };
      };
      tutaDesktop.enable = mkEnableOption "the official Tuta Desktop client";
      exportWatchers = mkOption {
        type = types.attrsOf (types.submodule ({name, ...}: {
          options = {
            enable = mkEnableOption "the ${name} mail export watcher";
            account = mkOption {
              type = types.str;
              default = name;
              description = "Hub account label or UUID.";
            };
            provider = providerOption "export_dir";
            address = stringOption "Email address for the imported account.";
            path = stringOption "Absolute directory containing exported .eml and .mbox files.";
            interval = intervalOption;
          };
        }));
        default = {};
        description = "Periodic imports of local mail exports.";
      };
      localBridgeSync = mkOption {
        type = types.attrsOf (types.submodule ({name, ...}: {
          options = {
            enable = mkEnableOption "the ${name} local IMAP bridge sync";
            account = mkOption {
              type = types.str;
              default = name;
              description = "Hub account label or UUID.";
            };
            provider = providerOption "protonmail";
            host = mkOption {
              type = loopback;
              default = bridge.listenHost;
              description = "Loopback address of the IMAP bridge.";
            };
            port = mkOption {
              type = types.port;
              default = bridge.imapPort;
              description = "IMAP bridge port.";
            };
            tls = mkOption {
              type = types.enum ["tls" "starttls" "plain"];
              default = "plain";
              description = "Security mode of the loopback IMAP bridge.";
            };
            username = stringOption "IMAP login name.";
            passwordFile = stringOption "Absolute runtime path to the IMAP password, outside the Nix store.";
            folders = mkOption {
              type = types.listOf types.str;
              default = ["INBOX"];
              description = "IMAP folders to import.";
            };
            interval = intervalOption;
          };
        }));
        default = {};
        description = "Periodic synchronization of loopback IMAP accounts.";
      };
    };
    agentProxy = {
      enable = lib.mkEnableOption "Spillway-compatible multi-account AI agent proxy";
      package = lib.mkOption {
        type = lib.types.package;
        default = packages.fleetix-agent-proxy;
        defaultText = lib.literalExpression "packages.fleetix-agent-proxy";
        description = "Agent proxy to run. Pin separately when worker qualification depends on the exact binary.";
      };
      externalUrl = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Existing agent proxy URL for clients, without starting a user proxy.";
      };
      usageKeyFile = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "File containing the read-only usage key for the local proxy daemon and T3 Code usage-limit registration.";
      };
      clientKeyFile = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional runtime file containing the inference client key shared with local or forwarded proxy clients (for example OpenCode).";
      };
      effectiveClientKeyFile = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        readOnly = true;
        internal = true;
        default =
          if proxyCfg.clientKeyFile != null
          then proxyCfg.clientKeyFile
          else if localProxy
          then "${proxyCfg.stateDir}/client-key"
          else null;
      };
      opencodeOpenaiPlugin = lib.mkOption {
        type = lib.types.nullOr lib.types.attrs;
        readOnly = true;
        internal = true;
        default =
          if proxyCfg.effectiveUrl != null && proxyCfg.effectiveClientKeyFile != null
          then {
            package = "${opencodeOpenaiPluginPackage}";
            options = {
              baseURL = "${proxyCfg.effectiveUrl}/backend-api/codex";
              clientKeyFile = proxyCfg.effectiveClientKeyFile;
            };
          }
          else null;
      };
      effectiveUrl = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        readOnly = true;
        internal = true;
        default =
          if localProxy
          then "http://${proxyCfg.bind}"
          else proxyCfg.externalUrl;
      };
      bind = lib.mkOption {
        type = lib.types.str;
        default = "127.0.0.1:8317";
        description = "Loopback bind address for fleetix-agent-proxy.";
      };
      paperclipListener = lib.mkEnableOption "the private Paperclip GPT-6.3 Astra worker socket";
      workerListener = {
        enable = lib.mkEnableOption "the OAuth-only Codex worker socket";
        unixSocket = lib.mkOption {
          type = types.strMatching "(%t|/run)/[A-Za-z0-9._/-]+";
          default = "%t/fleetix-agent-proxy/worker.sock";
          description = "Private Unix socket for scoped workers under %t or /run, with no parent traversal.";
        };
        allowedModels = lib.mkOption {
          type = types.listOf (types.addCheck (types.strMatching "[A-Za-z0-9._:/-]+") (model: let
            lower = lib.toLower model;
          in
            builtins.stringLength model
            <= 192
            && !(lib.hasInfix "claude" lower || lib.hasInfix "anthropic" lower)));
          default = [];
          description = "Exact Codex model names permitted on the worker socket; required when enabled.";
        };
      };
      googleWorkerListener = {
        enable = lib.mkEnableOption "the OAuth-only Google/Antigravity worker socket";
        unixSocket = lib.mkOption {
          type = types.strMatching "(%t|/run)/[A-Za-z0-9._/-]+";
          default = "%t/fleetix-agent-proxy/worker-google.sock";
          description = "Private Unix socket for scoped Google/Antigravity workers under %t or /run, with no parent traversal.";
        };
        allowedModels = lib.mkOption {
          type = types.listOf (types.addCheck (types.strMatching "[A-Za-z0-9._:/-]+") (model: let
            lower = lib.toLower model;
          in
            builtins.stringLength model
            <= 192
            && lib.hasPrefix "gemini-" lower
            && !(lib.hasInfix "claude" lower || lib.hasInfix "anthropic" lower || lib.hasInfix "gpt" lower || lib.hasInfix "openai" lower)));
          default = [];
          description = "Exact Gemini model names permitted on the Google worker socket; required when enabled.";
        };
      };
      discoverLocal = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Discover local user-session Antigravity, Claude/Meridian, and OpenCode/Codex credentials.";
      };
      registerT3Code = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Register fleetix-agent-proxy into T3 Code's usageLimitSources on start.";
      };
      t3codeHome = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "T3 Code base directory (defaults to XDG_DATA_HOME/t3code-native).";
      };
      stateDir = lib.mkOption {
        type = lib.types.str;
        default = "${config.xdg.dataHome}/fleetix-agent-proxy";
        description = "Directory holding auto-generated client/management keys and proxy state.";
      };
      authDir = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional directory of CLIProxyAPI/Spillway credential JSON files.";
      };
      accountDefaults = lib.mkOption {
        type = types.attrsOf (types.submodule {
          options = {
            plan = lib.mkOption {
              type = types.nullOr types.str;
              default = null;
              description = "Default plan for this account.";
            };
            tierMultiplier = lib.mkOption {
              type = types.nullOr types.number;
              default = null;
              description = "Positive default tier multiplier for this account.";
            };
          };
        });
        default = {};
        description = "Default plan and tier multiplier metadata, keyed by account.";
      };
      accountDefaultsFile = lib.mkOption {
        type = types.nullOr types.path;
        default = null;
        description = "Optional external JSON account defaults file, instead of inline account defaults.";
      };
      routingPolicy =
        setting (types.nullOr (types.submodule {
          options = {
            strategy = setting (types.enum ["tier_ascending" "capacity_balanced" "soonest_reset" "fill_first" "round_robin" "weighted_round_robin"]) "tier_ascending" "Account selection strategy.";
            apiKeyOrder = setting (types.enum ["keys_last" "keys_first" "subscriptions_only"]) "keys_last" "Where to rank API-key accounts.";
            sessionAffinitySecs = setting (types.ints.between 0 604800) 1800 "Session affinity lifetime in seconds.";
            preferredAccountId = setting (types.nullOr types.str) null "Optional preferred account.";
            failoverCooldownSecs = setting (types.ints.between 0 604800) 120 "Fallback quota cooldown in seconds.";
            switchOnServerError = setting types.bool true "Try another account on a pre-output upstream server error.";
            nearResetWaitSecs = setting types.ints.unsigned 15 "Maximum time to wait for an imminent reset; zero disables waiting.";
            firstByteTimeoutSecs = setting (types.ints.between 1 600) 120 "Maximum seconds to wait for the first upstream byte.";
            weeklyForecastRescue =
              setting (types.nullOr (types.submodule {
                options = {
                  enabled = lib.mkEnableOption "Gemini weekly quota forecast rescue";
                  enterPressure = setting (types.either types.float types.int) 0.75 "Pressure at which to start rescuing weekly quota.";
                  exitPressure = setting (types.either types.float types.int) 0.55 "Pressure at or below which to stop rescuing weekly quota.";
                  minCoverageSecs = setting types.ints.positive 3600 "Minimum measured coverage in seconds.";
                  snapshotTtlSecs = setting types.ints.positive 900 "Forecast lifetime in seconds.";
                };
              }))
              null "Optional Gemini weekly quota forecast rescue under tier-ascending routing.";
          };
        }))
        null "Startup routing policy. A saved runtime policy takes precedence until reset.";
      rollingStarter =
        setting (types.nullOr (types.submodule {
          options = {
            enabled = lib.mkEnableOption "rolling window starter requests";
            providerId = setting (types.nullOr (types.enum ["claude" "codex" "antigravity" "openai" "google"])) null "Optional provider to restrict the starter to.";
            modelId = setting (types.nullOr types.str) null "Optional default starter model.";
            mode = setting (types.enum ["opportunistic" "live_only" "synthetic"]) "opportunistic" "How to start rolling windows.";
            staggerMins = setting types.ints.unsigned 0 "Minimum minutes between synthetic starts.";
            activeHoursStart = setting activeHour null "Local hour to begin scheduled starts.";
            activeHoursEnd = setting activeHour null "Local hour to stop scheduled starts.";
            lanes = setting (types.listOf (types.enum ["claude" "codex" "antigravity" "google"])) [] "Lanes to include; empty means all supported lanes.";
            scopes = setting (types.listOf rollingScope) [] "Scopes to include; empty means all supported scopes.";
            scopeModels = setting (types.attrsOf types.str) {} "Starter model overrides keyed by quota scope.";
            opportunisticGraceMins = setting types.ints.unsigned 15 "Minutes to wait for live traffic before a synthetic start.";
            failureBackoffMins = setting types.ints.unsigned 30 "Minutes to wait before retrying a failed start.";
            touchHigherTiers = setting types.bool true "Allow starter requests to touch higher tiers.";
            maxLiveTouchBodyBytes = setting types.ints.unsigned 65536 "Largest live request body eligible for a starter touch.";
          };
        }))
        null "Startup rolling-window starter configuration. A saved runtime configuration takes precedence until reset.";
    };
    collector = {
      enable = lib.mkEnableOption "User-session AI provider usage collector timer";
      interval = lib.mkOption {
        type = lib.types.str;
        default = "5m";
        description = "How often to collect local Antigravity, Claude, and OpenCode quotas and push to Fleetix Hub.";
      };
      recoveryIdentities = lib.mkEnableOption "publishing validated Antigravity login emails from the local proxy to the private Hub";
      tokenFile = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional scoped collector token file; defaults to programs.fleetixHub.tokenFile.";
      };
      meridianUrl = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional loopback Meridian URL for Claude multi-profile quota observation.";
      };
      accountsFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "Optional value-free Canix account catalogue JSON file.";
      };
    };
    ompTracker = {
      enable = mkEnableOption "periodic OpenAI Codex quota snapshots from OMP";
      package = mkOption {
        type = types.package;
        description = "Package providing the omp binary used to produce quota snapshots.";
      };
      snapshotFile = mkOption {
        type = types.strMatching "/([^/]+/)*[^/]+";
        default = "${config.xdg.stateHome}/fleetix-hub/omp-usage.json";
        description = "Absolute path for the latest sanitized OMP quota snapshot.";
      };
      snapshotMode = mkOption {
        type = types.enum ["0600" "0640"];
        default = "0600";
        description = "File mode for the sanitized OMP quota snapshot. Use 0640 only inside a pre-created setgid directory owned by the collector's group so mktemp inherits group ownership.";
      };
      interval = mkOption {
        type = types.str;
        default = "5min";
        description = "How often to produce a new OMP usage snapshot.";
      };
    };
  };

  config = lib.mkMerge [
    {
      assertions = [
        {
          assertion = !(proxyCfg.enable && proxyCfg.externalUrl != null);
          message = "Fleetix Agent Proxy local and external modes are mutually exclusive.";
        }
        {
          assertion = proxyCfg.accountDefaults == {} || proxyCfg.accountDefaultsFile == null;
          message = "Fleetix Agent Proxy accountDefaults and accountDefaultsFile are mutually exclusive.";
        }
        {
          assertion = lib.all (entry: entry.tierMultiplier == null || entry.tierMultiplier > 0) (lib.attrValues proxyCfg.accountDefaults);
          message = "Fleetix Agent Proxy accountDefaults tierMultiplier values must be positive.";
        }
        {
          assertion = proxyCfg.rollingStarter == null || ((proxyCfg.rollingStarter.activeHoursStart == null) == (proxyCfg.rollingStarter.activeHoursEnd == null));
          message = "Fleetix Agent Proxy rollingStarter activeHoursStart and activeHoursEnd must both be set or both be unset.";
        }
        {
          assertion = isCanonicalSocketPath workerCfg.unixSocket;
          message = "Fleetix Agent Proxy worker socket must be a canonical path without empty, '.' or '..' components.";
        }
        {
          assertion = !workerCfg.enable || workerCfg.allowedModels != [];
          message = "Fleetix Agent Proxy worker listener requires a non-empty model allowlist.";
        }
        {
          assertion = isCanonicalSocketPath googleWorkerCfg.unixSocket;
          message = "Fleetix Agent Proxy Google worker socket must be a canonical path without empty, '.' or '..' components.";
        }
        {
          assertion = !googleWorkerCfg.enable || googleWorkerCfg.allowedModels != [];
          message = "Fleetix Agent Proxy Google worker listener requires a non-empty model allowlist.";
        }
        {
          assertion = !(workerCfg.enable && googleWorkerCfg.enable && workerSocketsCollide workerCfg.unixSocket googleWorkerCfg.unixSocket);
          message = "Fleetix Agent Proxy Codex and Google worker sockets must use distinct paths (and cannot mix %t/ with /run/user/ when UID is unavailable).";
        }
        {
          assertion = !proxyCfg.paperclipListener || lib.all (worker: !worker.enable || !workerSocketsCollide worker.unixSocket paperclipSocket) [workerCfg googleWorkerCfg];
          message = "Paperclip requires a dedicated worker socket.";
        }
      ];
    }
    (lib.mkIf ompTracker.enable {
      systemd.user.services.fleetix-hub-omp-snapshot = {
        Unit.Description = "Produce a private OMP OpenAI Codex quota snapshot";
        Service = {
          Type = "oneshot";
          ExecStart = toString ompSnapshot;
          UMask = "0077";
        };
      };
      systemd.user.timers.fleetix-hub-omp-snapshot = {
        Unit.Description = "Periodic OMP OpenAI Codex quota snapshots";
        Timer = {
          OnBootSec = "1min";
          OnUnitActiveSec = ompTracker.interval;
        };
        Install.WantedBy = ["timers.target"];
      };
    })
    (lib.mkIf cfg.enable {
      home.packages = [hubctl desktop] ++ lib.optional hasProxy proxy.wrapped;
      systemd.user.services = lib.mkMerge [
        {
          fleetix-hub-tray = {
            Unit = {
              Description = "Fleetix Hub notification tray";
              PartOf = ["graphical-session.target"];
              After = ["graphical-session.target"];
            };
            Service = {
              ExecStart = "${tray}/bin/fleetix-hub-tray";
              Restart = "on-failure";
              RestartSec = 10;
              # The tray opens the console in its own `fleetix-hub-console` scope,
              # so stopping the tray leaves an open console alone.
            };
            Install.WantedBy = ["graphical-session.target"];
          };
        }
        (lib.mkIf (proxyCfg.enable && hasProxy) {
          fleetix-hub-codex-reset = {
            Unit = {
              Description = "Check an explicitly armed one-shot Codex reset";
              After = ["fleetix-agent-proxy.service"];
              ConditionPathExists = "%S/fleetix-hub/codex-reset/once.json";
            };
            Service = {
              Type = "oneshot";
              ExecStart = "${hubctl}/bin/hubctl providers codex-reset check";
              UMask = "0077";
              TimeoutStartSec = "2min";
            };
          };
          fleetix-agent-proxy = {
            Unit = {
              Description = "Fleetix Spillway-compatible multi-account AI agent proxy";
              After =
                ["network-online.target"]
                ++ lib.optional (config.nix-provenance.antigravity.googleAuth.enable or false) "nix-provenance-antigravity-google-auth.service";
              Before = ["t3code.service"];
            };
            Service = {
              ExecStart =
                escapeSystemdExecArgs (
                  [
                    "${proxy.wrapped}/bin/fleetix-agent-proxy"
                    "serve"
                    "--bind"
                    proxyCfg.bind
                    "--state-dir"
                    proxyCfg.stateDir
                    "--hub-url"
                    cfg.url
                    "--hub-token-file"
                    (
                      if collectorCfg.tokenFile != null
                      then collectorCfg.tokenFile
                      else cfg.tokenFile
                    )
                  ]
                  ++ lib.optionals (proxyCfg.authDir != null) ["--auth-dir" proxyCfg.authDir]
                  ++ lib.optionals (proxyCfg.clientKeyFile != null) ["--client-key-file" proxyCfg.clientKeyFile]
                  ++ lib.optionals (proxyCfg.usageKeyFile != null) ["--usage-key-file" proxyCfg.usageKeyFile]
                  ++ lib.optionals (effectiveAccountDefaultsFile != null) ["--account-defaults-file" effectiveAccountDefaultsFile]
                  ++ lib.optionals (routingConfigFile != null) ["--routing-config-file" routingConfigFile]
                  ++ lib.optional proxyCfg.discoverLocal "--discover-local"
                  ++ lib.optionals (proxyCfg.registerT3Code && !useDeclarativeT3Registration) [
                    "--register-t3code"
                    "--t3code-home"
                    t3codeHome
                  ]
                )
                + lib.optionalString workerCfg.enable (
                  " \"--worker-unix-socket\" ${workerSocketArg} "
                  + escapeSystemdExecArgs (map (model: "--worker-allowed-models=${model}") workerCfg.allowedModels)
                )
                + lib.optionalString proxyCfg.paperclipListener " \"--paperclip-unix-socket\" ${escapeSocketArg paperclipSocket}"
                + lib.optionalString googleWorkerCfg.enable (
                  " \"--google-worker-unix-socket\" ${googleWorkerSocketArg} "
                  + escapeSystemdExecArgs (map (model: "--google-worker-allowed-models=${model}") googleWorkerCfg.allowedModels)
                );
              Restart = "on-failure";
              RestartSec = 5;
              UMask = "0077";
            };
            Install.WantedBy = ["default.target"];
          };
        })
        (lib.mkIf (collectorCfg.enable && hasProxy) {
          fleetix-hub-collector = {
            Unit = {
              Description = "Collect user-session AI provider quotas and sync to Fleetix Hub";
              After = ["network-online.target"] ++ lib.optional proxyCfg.enable "fleetix-agent-proxy.service";
            };
            Service = {
              Type = "oneshot";
              Environment = lib.optional (collectorCfg.tokenFile != null) "HUB_TOKEN_FILE=${collectorCfg.tokenFile}";
              ExecStart = lib.concatStringsSep " " (
                [
                  "${hubctl}/bin/hubctl"
                  "providers"
                  "collect"
                  "--claim-ops"
                ]
                ++ lib.optional (collectorCfg.recoveryIdentities && proxyCfg.enable) "--recovery-identities"
                ++ lib.optionals (collectorCfg.meridianUrl != null) ["--meridian-url" (lib.escapeShellArg collectorCfg.meridianUrl)]
                ++ lib.optionals (collectorCfg.accountsFile != null) ["--accounts-file" (lib.escapeShellArg (toString collectorCfg.accountsFile))]
                ++ lib.optionals proxyCfg.enable [
                  "--proxy-url"
                  (lib.escapeShellArg "http://${proxyCfg.bind}")
                  "--proxy-management-key-file"
                  (lib.escapeShellArg "${proxyCfg.stateDir}/management-key")
                ]
              );
              UMask = "0077";
            };
          };
        })
      ];
      systemd.user.timers.fleetix-hub-codex-reset = lib.mkIf localProxy {
        Unit.Description = "Watch for OpenAI weekly Codex quota exhaustion";
        Timer = {
          OnCalendar = "*-*-* *:00/2:00";
          AccuracySec = "10s";
        };
        Install.WantedBy = ["timers.target"];
      };
      systemd.user.timers.fleetix-hub-collector = lib.mkIf (collectorCfg.enable && hasProxy) {
        Unit.Description = "Periodic AI provider usage collection for Fleetix Hub";
        Timer = {
          OnBootSec = "1m";
          OnUnitActiveSec = collectorCfg.interval;
          RandomizedDelaySec = "30s";
        };
        Install.WantedBy = ["timers.target"];
      };
      # The console's palette follows the theme broker's semantic roles; the
      # hub reads `$XDG_CONFIG_HOME/fleetix-hub/theme.json` (apps/desktop
      # `theme.rs` PALETTE keys) and keeps its built-in value for any key
      # left out.
      xdg.configFile."fleetix-hub/theme.json" = lib.mkIf ((options ? themeBroker) && (config.themeBroker.enable or false)) {
        text = let
          inherit (config.themeBroker.selected.roles) ui status;
        in
          builtins.toJSON (lib.mapAttrs (_: color: color.withHashtag) {
            bg = ui.background;
            panel = ui.backgroundAlt;
            card = ui.surface;
            elevated = ui.surfaceAlt;
            inherit (ui) border;
            text = ui.foreground;
            textMuted = ui.foregroundMuted;
            inherit (ui) accent;
            inherit (ui) focus;
            ok = status.success;
            warn = status.warning;
            bad = status.error;
            inherit (status) info;
          });
      };
    })
    (lib.mkIf (cfg.enable && cfg.mail.enable) {
      assertions = [
        {
          assertion = lib.all (name: builtins.match "[A-Za-z0-9_.-]+" name != null) (lib.attrNames exports ++ lib.attrNames localSyncs);
          message = "Fleetix Hub mail watcher and bridge sync names must be safe systemd unit suffixes.";
        }
        {
          assertion = lib.all (entry: lib.hasPrefix "/" entry.path) (lib.attrValues exports);
          message = "Fleetix Hub mail export watchers need an absolute directory.";
        }
        {
          assertion = lib.all (entry: lib.hasPrefix "/" entry.passwordFile && !lib.hasPrefix "/nix/store/" entry.passwordFile) (lib.attrValues localSyncs);
          message = "Fleetix Hub mail bridge sync needs an absolute runtime password path outside the Nix store.";
        }
      ];
      home.packages = lib.optional bridge.enable bridgePackage ++ lib.optional cfg.mail.tutaDesktop.enable pkgs.tutanota-desktop;
      systemd.user.services =
        lib.optionalAttrs bridge.enable {
          fleetix-hub-proton-bridge = {
            Unit =
              {Description = "Fleetix Hub local Proton Mail bridge";}
              // lib.optionalAttrs useHydroxide {
                ConditionPathExists = "%h/.config/hydroxide/auth.json";
              };
            Service = {
              ExecStart =
                if useHydroxide
                then "${pkgs.hydroxide}/bin/hydroxide -imap-host ${bridge.listenHost} -imap-port ${toString bridge.imapPort} -smtp-host ${bridge.listenHost} -smtp-port ${toString bridge.smtpPort} serve"
                else "${pkgs.protonmail-bridge}/bin/protonmail-bridge --noninteractive";
              Restart = "on-failure";
              RestartSec = 10;
              UMask = "0077";
            };
            Install.WantedBy = ["default.target"];
          };
        }
        // clientJobs "import" (lib.mapAttrs (_: entry:
          jobService "Import Fleetix Hub mail export" "ConditionDirectoryNotEmpty" entry.path [] [
            "import"
            "--account"
            entry.account
            "--provider"
            entry.provider
            "--address"
            entry.address
            "--"
            entry.path
          ])
        exports)
        // clientJobs "bridge-sync" (lib.mapAttrs (_: entry:
          jobService "Sync local IMAP mail to Fleetix Hub" "ConditionPathExists" entry.passwordFile (lib.optional bridge.enable "fleetix-hub-proton-bridge.service") [
            "sync-imap"
            "--account"
            entry.account
            "--provider"
            entry.provider
            "--host"
            entry.host
            "--port"
            entry.port
            "--tls"
            entry.tls
            "--username"
            entry.username
            "--password-file"
            entry.passwordFile
            "--folders"
            (lib.concatStringsSep "," entry.folders)
          ])
        localSyncs);
      systemd.user.paths = clientJobs "import" (lib.mapAttrs (_: jobPath) exports);
      systemd.user.timers = clientJobs "bridge-sync" (lib.mapAttrs (_: jobTimer) localSyncs);
      systemd.user.tmpfiles.rules =
        lib.mapAttrsToList (_: entry: ''d ${builtins.toJSON (lib.replaceStrings ["%"] ["%%"] entry.path)} 0700 - - -'')
        exports;
    })
    (lib.mkIf (localProxy && t3codeEnabled) {
      systemd.user.services.t3code.Unit = {
        Wants = ["fleetix-agent-proxy.service"];
        After = ["fleetix-agent-proxy.service"];
      };
    })
    (lib.optionalAttrs (lib.hasAttrByPath ["programs" "t3code" "server" "environment"] options) {
      programs.t3code.server.environment = lib.mkIf (t3codeEnabled && proxyCfg.effectiveUrl != null) {
        T3_ANTIGRAVITY_TRUSTED_POOL_PROXY_URL = proxyCfg.effectiveUrl;
        CLOUD_CODE_URL = proxyCfg.effectiveUrl;
      };
    })
    (lib.optionalAttrs hasDeclarativeT3UsageSources {
      programs.t3code.usageLimitSources =
        lib.mkIf (
          useDeclarativeT3Registration && (localProxy || (proxyCfg.externalUrl != null && proxyCfg.usageKeyFile != null))
        ) {
          fleetix-proxy = {
            enable = true;
            kind = "cliproxy";
            label = "Fleetix Agent Proxy";
            url = proxyCfg.effectiveUrl;
            managementKeyFile =
              if proxyCfg.usageKeyFile != null
              then proxyCfg.usageKeyFile
              else "${proxyCfg.stateDir}/usage-key";
            optional = proxyCfg.usageKeyFile == null;
          };
        };
    })
  ];
}
