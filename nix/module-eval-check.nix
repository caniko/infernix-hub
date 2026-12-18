# Cheap eval-only checks for the NixOS module. Two systems are evaluated: the
# hub alone (all fixtures) and the hub next to the real infernix ComfyUI +
# llama-swap modules. Each check builds only a runCommand.
{
  pkgs,
  module,
  agentProxyForwardModule,
  infernixModule,
}: let
  inherit (pkgs) lib;
  system = pkgs.stdenv.hostPlatform.system;

  mkSystem = modules:
    import (pkgs.path + "/nixos/lib/eval-config.nix") {
      inherit system;
      inherit modules;
    };

  fixture = mkSystem [
    module
    ({config, ...}: {
      system.stateVersion = config.system.nixos.release;
      networking.hostName = "evalhost";
      services.fleetix-hub.enable = true;
      # Drive the real migration launcher without building the Rust daemon or
      # connecting to a database.
      services.fleetix-hub.package = pkgs.writeShellScriptBin "fleetix-hubd" ''
        set -eu
        [[ "$*" == "migrate --check" ]]
        echo attempt >> attempts
        if [[ "$TEST_MODE" == recover && $(wc -l < attempts) == 2 ]]; then
          exit 0
        fi
        echo "$TEST_ERROR" >&2
        exit "$TEST_STATUS"
      '';
    })
  ];

  live = mkSystem [
    module
    infernixModule
    ({config, ...}: {
      system.stateVersion = config.system.nixos.release;
      networking.hostName = "evalhost";
      services.infernix.gpu = {
        vendor = "amd";
        inherit pkgs;
      };
      services.infernix.comfyui = {
        enable = true;
        # Eval only: never built, only its path is rendered into ExecStart.
        package = pkgs.hello;
      };
      services.infernix.llama-swap = {
        enable = true;
        modelsDir = "/var/lib/infernix-models";
      };
      services.fleetix-hub = {
        enable = true;
        fleetStatusFile = "/var/lib/fleet-status/fleet.json";
        secretInventoryFile = "/var/lib/secret-inventory/inventory.json";
        feeds.syndb = {
          endpoint = "https://s3-west.nrp-nautilus.io";
          region = "us-east-1";
          bucket = "syndb-status";
          key = "report.json";
          intervalSecs = 300;
          staleAfterSecs = 2700;
          credentials.accessKeyId = "/run/agenix/syndb-status-key-id";
          credentials.secretAccessKey = "/run/agenix/syndb-status-secret";
        };
        renewals = [
          {
            key = "eval-token";
            title = "Eval token";
            urls = ["https://example.org/oauth/apps"];
            expiryKind = "provider";
          }
        ];
        mail = {
          enable = true;
          accounts = {
            general = {
              owner = "can";
              label = "general";
              provider = "imap";
              transport = "client_push";
              address = "general@example.org";
            };
            confidential = {
              owner = "can";
              label = "confidential";
              provider = "imap";
              transport = "client_push";
              address = "confidential@example.org";
              biPrivacy = "local_only";
            };
          };
          bi = {
            enable = true;
            llm = {
              enable = true;
              baseUrl = "http://localhost/v1";
              unixSocket = "/run/canix-omp-mail-bi/mail-bi.sock";
              model = "antigravity/neon2astra";
            };
            localLlm = {
              enable = true;
              model = "gemma-4-12b-heretic";
            };
          };
        };
      };
    })
  ];

  # A presigned URL pasted as a feed endpoint: the config must refuse to
  # render it, even when evaluated on its own.
  presigned = mkSystem [
    module
    ({config, ...}: {
      system.stateVersion = config.system.nixos.release;
      services.fleetix-hub = {
        enable = true;
        feeds.leak = {
          endpoint = "https://s3.example.org/b/k?X-Amz-Signature=deadbeef";
          region = "us-east-1";
          bucket = "b";
          key = "k";
          intervalSecs = 300;
          staleAfterSecs = 600;
          credentials.accessKeyId = "/run/agenix/a";
          credentials.secretAccessKey = "/run/agenix/b";
        };
      };
    })
  ];

  nonLoopbackLocalMailLlm = mkSystem [
    module
    ({config, ...}: {
      system.stateVersion = config.system.nixos.release;
      services.fleetix-hub = {
        enable = true;
        mail = {
          enable = true;
          bi = {
            enable = true;
            localLlm = {
              enable = true;
              baseUrl = "https://api.example.org/v1";
              model = "gemma-4-12b-heretic";
            };
          };
        };
      };
    })
  ];

  fixtureHub = fixture.config.systemd.services.fleetix-hub;
  fixtureMigration = fixture.config.systemd.services."harbor-db-fleetix-hub";
  fixtureCheck = fixture.config.systemd.services."harbor-db-fleetix-hub-check";
  fixtureActivation = fixture.config.systemd.services.harbor-db-fleetix-hub-activate;

  external = database:
    (fixture.extendModules {
      modules = [
        {
          services.fleetix-hub = {
            database = {createLocally = false;} // database;
            systemd.onFailure = ["hub-alert.service"];
          };
        }
      ];
    }).config.systemd.services;
  externalUrl = "postgresql://db.example.invalid/fleetix-hub";
  remote = external {url = externalUrl;};
  secret = external {urlFile = "/run/agenix/hub-db-url";};

  liveHub = live.config.systemd.services.fleetix-hub;
  # ComfyUI enabled but the hub on its fixture: an on-demand ComfyUI must not
  # be pulled in at boot by the hub.
  fixtureComfyHub =
    (live.extendModules {
      modules = [{services.fleetix-hub.integrations.comfy = "fixture";}];
    }).config.systemd.services.fleetix-hub;
  liveMigration = live.config.systemd.services."harbor-db-fleetix-hub";
  liveCheck = live.config.systemd.services."harbor-db-fleetix-hub-check";
  liveSeed = liveHub.environment.HUB_SEED_FILE;

  forwardGuarded = mkSystem [
    agentProxyForwardModule
    ({config, ...}: {
      system.stateVersion = config.system.nixos.release;
      services.fleetixAgentProxyForward = {
        enable = true;
        targetHost = "10.100.0.1";
        guardInterface = "wg-home";
      };
    })
  ];

  forwardUnguarded = mkSystem [
    agentProxyForwardModule
    ({config, ...}: {
      system.stateVersion = config.system.nixos.release;
      services.fleetixAgentProxyForward = {
        enable = true;
        listenAddress = "127.0.0.2";
        port = 9317;
        targetHost = "proxy.example.internal";
        targetPort = 8443;
      };
    })
  ];

  forwardBadGuard = mkSystem [
    agentProxyForwardModule
    ({config, ...}: {
      system.stateVersion = config.system.nixos.release;
      services.fleetixAgentProxyForward = {
        enable = true;
        targetHost = "proxy.example.internal";
        guardInterface = "wg-home";
      };
    })
  ];

  forwardDisabled = mkSystem [
    agentProxyForwardModule
    ({config, ...}: {
      system.stateVersion = config.system.nixos.release;
      services.fleetixAgentProxyForward = {
        enable = false;
        targetHost = "10.100.0.1";
      };
    })
  ];
in {
  # Hub alone, every integration fixture: fixture company, no seed, and the
  # harbor-db migration gate enabled with local PostgreSQL.
  module-eval-fixture = assert fixtureHub.environment.HUB_COMPANY_ID == "fixture-company";
  assert fixtureHub.environment.HUB_MIGRATE_ON_START == "0";
  assert !(fixtureHub.environment ? HUB_SEED_FILE);
  assert !(fixtureHub.environment ? LLM_URL);
  assert !(fixtureHub.environment ? HUB_FLEET_STATUS_FILE);
  assert !(fixtureHub.environment ? HUB_SECRET_INVENTORY_FILE);
  assert !(fixtureHub.environment ? HUB_FEEDS_CONFIG);
  assert !(builtins.tryEval presigned.config.systemd.services.fleetix-hub.environment.HUB_FEEDS_CONFIG).success;
  assert !(builtins.tryEval nonLoopbackLocalMailLlm.config.systemd.services.fleetix-hub.environment.HUB_MAIL_CONFIG).success;
  assert !(fixtureHub.serviceConfig ? BindReadOnlyPaths);
  assert fixture.config.services.harbor-db.projects."fleetix-hub".enable;
  assert lib.elem "fleetix-hub.service" fixtureMigration.requiredBy;
  assert lib.elem "fleetix-hub.service" fixtureMigration.before;
  assert lib.elem "postgresql-setup.service" fixtureMigration.requires;
  assert lib.elem "postgresql.service" fixtureHub.partOf;
  assert lib.elem "postgresql.service" fixtureActivation.wantedBy;
  assert lib.elem "harbor-db-fleetix-hub.service" fixtureActivation.requires;
  assert !(fixtureHub.unitConfig ? StartLimitBurst);
  assert fixtureHub.unitConfig.StartLimitIntervalSec == 0;
  assert fixtureHub.serviceConfig.Restart == "on-failure";
  assert fixtureHub.serviceConfig.RestartSec == 5;
  assert fixtureHub.serviceConfig.RestartPreventExitStatus == 78;
  assert fixtureHub.onFailure == [];
  assert fixtureMigration.serviceConfig.Type == "oneshot";
  assert !(fixtureMigration.serviceConfig ? Restart);
  assert fixtureCheck.serviceConfig.Type == "oneshot";
  assert remote.fleetix-hub.partOf == [];
  assert !(lib.elem "postgresql.service" remote.harbor-db-fleetix-hub-activate.wantedBy);
  assert lib.elem "network-online.target" remote.harbor-db-fleetix-hub.after;
  assert lib.elem "network-online.target" remote.harbor-db-fleetix-hub.wants;
  assert remote.harbor-db-fleetix-hub.environment.DATABASE_URL == externalUrl;
  assert !(secret.harbor-db-fleetix-hub.environment ? DATABASE_URL);
  assert remote.fleetix-hub.onFailure == ["hub-alert.service"];
  assert remote.harbor-db-fleetix-hub.onFailure == ["hub-alert.service"];
  assert lib.elem "--check" fixture.config.services.harbor-db.projects."fleetix-hub".runner.checkArgs;
  assert fixture.config.services.postgresql.enable;
  assert lib.any (db: db == "fleetix-hub") fixture.config.services.postgresql.ensureDatabases;
    pkgs.runCommand "fleetix-hub-module-eval-fixture" {
      nativeBuildInputs = [pkgs.jq];
      hubEnv = builtins.toJSON fixtureHub.environment;
      migrationLauncher = fixture.config.services.harbor-db.projects.fleetix-hub.runner.executable;
    } ''
      set -eu
      printf "%s" "$hubEnv" > env.json
      jq -e '.HUB_COMPANY_ID == "fixture-company"' env.json
      jq -e '.HUB_MIGRATE_ON_START == "0"' env.json
      jq -e 'has("HUB_SEED_FILE") | not' env.json
      jq -e 'has("LLM_URL") | not' env.json
      jq -e 'has("HUB_FLEET_STATUS_FILE") | not' env.json
      manifest=$(sed -n 's/.*--manifest //p' ${fixtureCheck.serviceConfig.ExecStart})
      test -f "$manifest"
      grep -F '"migrate","--check"' "$manifest"

      transient="Error: error communicating with database: No such file or directory (os error 2)"
      TEST_MODE=recover TEST_ERROR="$transient" TEST_STATUS=1 "$migrationLauncher" migrate --check
      test "$(wc -l < attempts)" -eq 2

      expect_failure() {
        : > attempts
        local status=0
        TEST_MODE=fail TEST_ERROR="$1" TEST_STATUS="$2" "$migrationLauncher" migrate --check || status=$?
        test "$status" -eq "$2"
        test "$(wc -l < attempts)" -eq "$3"
      }
      expect_failure "$transient" 1 3
      expect_failure "$transient" 78 1
      expect_failure "Error: schema mismatch" 1 1
      touch $out
    '';

  # Hub next to real infernix ComfyUI and llama-swap: the generated seed
  # carries the loopback ComfyUI engine plus the admission policy, and the
  # assistant points at llama-swap.
  module-eval-live = assert liveHub.environment.HUB_COMFY == "live";
  assert liveHub.environment.HUB_ASSISTANT == "live";
  assert liveHub.environment.LLM_URL == "http://127.0.0.1:8013/v1";
  assert liveHub.environment.LLM_MODEL == "qwen3.8-27b";
  assert liveHub.environment.HUB_MIGRATE_ON_START == "0";
  assert liveHub.environment.HUB_FLEET_STATUS_FILE == "/var/lib/fleet-status/fleet.json";
  assert liveHub.environment.HUB_SECRET_INVENTORY_FILE == "/var/lib/secret-inventory/inventory.json";
  # The directory, not the file: atomic replacements must stay visible.
  assert lib.elem "/var/lib/fleet-status" liveHub.serviceConfig.BindReadOnlyPaths;
  assert lib.elem "/var/lib/secret-inventory" liveHub.serviceConfig.BindReadOnlyPaths;
  # Feed keys reach the unit as credentials; the config names only their ids.
  assert lib.elem "feed-syndb-access-key-id:/run/agenix/syndb-status-key-id" liveHub.serviceConfig.LoadCredential;
  assert lib.elem "feed-syndb-secret-access-key:/run/agenix/syndb-status-secret" liveHub.serviceConfig.LoadCredential;
  assert lib.elem "comfyui.service" liveHub.after;
  assert lib.elem "llama-swap.service" liveHub.after;
  assert lib.elem "comfyui.service" liveHub.wants;
  assert lib.elem "llama-swap.service" liveHub.wants;
  assert !(lib.elem "comfyui.service" fixtureComfyHub.wants);
  assert lib.elem "llama-swap.service" fixtureComfyHub.wants;
  assert live.config.services.harbor-db.projects."fleetix-hub".enable;
  assert lib.elem "fleetix-hub.service" liveMigration.requiredBy;
  assert lib.elem "--check" live.config.services.harbor-db.projects."fleetix-hub".runner.checkArgs;
    pkgs.runCommand "fleetix-hub-module-eval-live" {
      nativeBuildInputs = [pkgs.jq];
      hubEnv = builtins.toJSON liveHub.environment;
    } ''
      set -eu
      printf "%s" "$hubEnv" > env.json
      jq -e '.HUB_COMFY == "live"' env.json
      jq -e '.HUB_ASSISTANT == "live"' env.json
      jq -e '.LLM_URL == "http://127.0.0.1:8013/v1"' env.json
      jq -e '.HUB_MIGRATE_ON_START == "0"' env.json
      jq -e '.HUB_FLEET_STATUS_FILE == "/var/lib/fleet-status/fleet.json"' env.json

      jq -e '.engines | length == 1' ${liveSeed}
      jq -e '.engines[0].id == "comfy-evalhost"' ${liveSeed}
      jq -e '.engines[0].base_url == "http://127.0.0.1:8188"' ${liveSeed}
      jq -e '.engines[0].capabilities.admission == {
        "max_in_flight": 1,
        "defer_while_llm_loaded": true,
        "llm_running_url": "http://127.0.0.1:8013/running",
        "defer_on_unknown_work": true
      }' ${liveSeed}
      jq -e '.personas == [] and .accounts == []' ${liveSeed}
      jq -e '.renewals | length == 1' ${liveSeed}
      jq -e '.renewals[0].key == "eval-token"' ${liveSeed}
      jq -e '.renewals[0].urls == ["https://example.org/oauth/apps"]' ${liveSeed}
      jq -e '.renewals[0].expiry_kind == "provider"' ${liveSeed}
      jq -e '.syndb == {
        "kind": "s3", "endpoint": "https://s3-west.nrp-nautilus.io", "region": "us-east-1",
        "bucket": "syndb-status", "key": "report.json",
        "access_key_id_file": "feed-syndb-access-key-id",
        "secret_access_key_file": "feed-syndb-secret-access-key",
        "interval_secs": 300, "stale_after_secs": 2700, "min_status": "warn"
      }' ${liveHub.environment.HUB_FEEDS_CONFIG}
      ! grep -q agenix ${liveHub.environment.HUB_FEEDS_CONFIG}
      jq -e '.bi.interval_seconds == 300 and .bi.max_age_days == 30 and .bi.llm.unix_socket == "/run/canix-omp-mail-bi/mail-bi.sock" and .bi.local_llm.enable == true and .bi.local_llm.model == "gemma-4-12b-heretic" and (.accounts | map(select(.label == "general"))[0].bi_privacy == "cloud_allowed") and (.accounts | map(select(.label == "confidential"))[0].bi_privacy == "local_only")' ${liveHub.environment.HUB_MAIL_CONFIG}
      manifest=$(sed -n 's/.*--manifest //p' ${liveCheck.serviceConfig.ExecStart})
      test -f "$manifest"
      grep -F '"migrate","--check"' "$manifest"
      touch $out
    '';

  module-eval-agent-proxy-forward = let
    guardedSock = forwardGuarded.config.systemd.sockets.fleetix-agent-proxy-forward;
    guardedSvc = forwardGuarded.config.systemd.services.fleetix-agent-proxy-forward;
    unguardedSock = forwardUnguarded.config.systemd.sockets.fleetix-agent-proxy-forward;
    unguardedSvc = forwardUnguarded.config.systemd.services.fleetix-agent-proxy-forward;
  in
    assert guardedSock.listenStreams == ["127.0.0.1:8317"];
    assert lib.elem "nftables.service" guardedSock.requires;
    assert forwardGuarded.config.systemd.services ? nftables;
    assert lib.elem "nftables.service" guardedSock.after;
    assert guardedSvc.serviceConfig.DynamicUser;
    assert guardedSvc.serviceConfig.NoNewPrivileges;
    assert guardedSvc.serviceConfig.PrivateDevices;
    assert guardedSvc.serviceConfig.ProtectHome;
    assert guardedSvc.serviceConfig.ProtectSystem == "strict";
    assert lib.hasInfix "systemd-socket-proxyd" guardedSvc.serviceConfig.ExecStart;
    assert lib.hasInfix "10.100.0.1:8317" guardedSvc.serviceConfig.ExecStart;
    assert lib.hasInfix ''oifname != "wg-home" ip daddr 10.100.0.1 tcp dport 8317 drop'' forwardGuarded.config.networking.nftables.tables.fleetix-agent-proxy.content;
    assert unguardedSock.listenStreams == ["127.0.0.2:9317"];
    assert !(lib.elem "nftables.service" unguardedSock.requires);
    assert !(forwardUnguarded.config.networking.nftables.tables ? fleetix-agent-proxy);
    assert lib.hasInfix "proxy.example.internal:8443" unguardedSvc.serviceConfig.ExecStart;
    assert lib.any (a: !a.assertion) forwardBadGuard.config.assertions;
    assert !(forwardDisabled.config.systemd.sockets ? fleetix-agent-proxy-forward);
    assert !(forwardDisabled.config.networking.nftables.tables ? fleetix-agent-proxy);
      pkgs.runCommand "fleetix-hub-module-eval-agent-proxy-forward" {} ''
        touch $out
      '';

  module-eval-operations = let
    opsSys = mkSystem [
      module
      ({config, ...}: {
        system.stateVersion = config.system.nixos.release;
        boot.isContainer = true;
        networking.hostName = "evalhost";
        services.fleetix-hub = {
          enable = true;
          package = pkgs.hello;
          bind = "10.0.0.5:8470";
          publicUrl = "http://10.0.0.5:8470";
          systemd = {
            stopIfChanged = false;
            limitCoreZero = true;
            extraReadWritePaths = ["/var/lib/example-extra"];
            extraSupplementaryGroups = ["example-group"];
          };
          n8nPublish = {
            url = "http://127.0.0.1:5678";
            platforms = ["mastodon"];
            webhookTokenFile = "/run/agenix/n8n-webhook-token";
          };
          readinessCheck.enable = true;
          failureLogger.enable = true;
          localTokens = {
            enable = true;
            clientAclUids = [1000];
            privateTokens = ["operator" "console"];
            clientTokens = ["agent" "collector"];
            retireTokens = ["legacy"];
            extraPrivateFiles."hub-url" = "http://127.0.0.1:8470";
          };
          loopbackProxy = {
            enable = true;
            listenAddress = "127.0.0.1:8470";
          };
          modelSourceGrants.collector-grant = {
            id = "c57ca31d-046a-474e-ab31-414123838333";
            principalName = "collector";
            unixUser = "operator";
            providers = ["openai"];
            evidence = [];
            canClaim = true;
          };
          operatorConsole = {
            enable = true;
            operatorUser = "operator";
            operatorUid = 1000;
            tokenFile = "/var/lib/fleetix-hub/tokens/console";
            desktopPackage = pkgs.hello;
          };
          ompIngest = {
            enable = true;
            snapshotOwner = "operator";
            tokenFile = "/var/lib/fleetix-hub/tokens/omp-collector";
            user = "operator";
            hubctlPackage = pkgs.hello;
          };
          mcpHealthCheck = {
            enable = true;
            user = "operator";
            uid = 1000;
            command = "/run/current-system/sw/bin/example-mcp";
          };
        };
      })
    ];
    opsCfg = opsSys.config;
    failed = builtins.filter (a: !a.assertion) opsCfg.assertions;
    hubSvc = opsCfg.systemd.services.fleetix-hub;
    consoleSvc = opsCfg.systemd.services."fleetix-hub-console@";
    ompSvc = opsCfg.systemd.services.fleetix-hub-omp-ingest;
    grantOp = opsCfg.services.harbor-db.projects.fleetix-hub.operations.collector-grant;
    overlappingLoopbackSys = mkSystem [
      module
      ({config, ...}: {
        system.stateVersion = config.system.nixos.release;
        boot.isContainer = true;
        services.fleetix-hub = {
          enable = true;
          package = pkgs.hello;
          loopbackProxy.enable = true;
        };
      })
    ];
    overlappingLoopbackFailed = builtins.filter (a: !a.assertion) overlappingLoopbackSys.config.assertions;
    urlFileSys = mkSystem [
      module
      ({config, ...}: {
        system.stateVersion = config.system.nixos.release;
        boot.isContainer = true;
        services.fleetix-hub = {
          enable = true;
          package = pkgs.hello;
          database.urlFile = "/run/agenix/hub-database-url";
          modelSourceGrants.collector-grant = {
            id = "c57ca31d-046a-474e-ab31-414123838333";
            principalName = "collector";
            unixUser = "operator";
            providers = ["openai"];
            evidence = [];
            canClaim = true;
          };
        };
      })
    ];
    urlFileGrantOp = urlFileSys.config.services.harbor-db.projects.fleetix-hub.operations.collector-grant;
  in
    assert lib.assertMsg (failed == []) "operations eval assertions failed: ${lib.concatMapStringsSep "; " (a: a.message) failed}";
    assert !hubSvc.stopIfChanged;
    assert hubSvc.serviceConfig.LimitCORE == 0;
    assert lib.elem "n8n-webhook-token:/run/agenix/n8n-webhook-token" hubSvc.serviceConfig.LoadCredential;
    assert opsCfg.services.fleetix-hub.environment.N8N_PUBLISH_PLATFORMS == "mastodon";
    assert hubSvc.environment.N8N_PUBLISH_PLATFORMS == "mastodon";
    assert lib.elem "fleetix-hub-failed.service" hubSvc.onFailure;
    assert opsCfg.systemd.services ? fleetix-hub-tokens;
    assert opsCfg.systemd.sockets.fleetix-hub-loopback.listenStreams == ["127.0.0.1:8470"];
    assert consoleSvc.serviceConfig.User == "fleetix-console";
    assert consoleSvc.serviceConfig.LoadCredential == ["hub-token:/var/lib/fleetix-hub/tokens/console"];
    assert ompSvc.serviceConfig.LoadCredential == ["hub-token:/var/lib/fleetix-hub/tokens/omp-collector"];
    assert opsCfg.systemd.paths ? fleetix-hub-omp-ingest;
    assert opsCfg.systemd.timers ? fleetix-hub-mcp-health;
    assert grantOp.enable && grantOp.phase == "schema";
    assert builtins.any (a: lib.hasInfix "loopbackProxy.listenAddress" a.message) overlappingLoopbackFailed;
    assert urlFileGrantOp.runner.executable == "bin/fleetix-hub-grant-psql";
    assert !(lib.elem urlFileSys.config.services.fleetix-hub.database.url urlFileGrantOp.runner.args);
    assert lib.hasInfix "fleetix-hub-grant-psql" urlFileGrantOp.runner.checkCommand;
    assert !(lib.hasInfix urlFileSys.config.services.fleetix-hub.database.url urlFileGrantOp.runner.checkCommand);
      pkgs.runCommand "fleetix-hub-module-eval-operations" {} ''
        touch $out
      '';
}
