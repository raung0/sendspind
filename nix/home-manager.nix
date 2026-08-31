{ package }:
{ config, lib, pkgs, ... }:
let
  inherit (lib) mkEnableOption mkIf mkOption types;
  cfg = config.services.sendspind;

  args = [
    "--sink"
    cfg.sink
    "--port"
    (toString cfg.port)
    "--pipewire-latency-ms"
    (toString cfg.pipewireLatencyMs)
    "--min-buffer-ms"
    (toString cfg.minBufferMs)
    "--required-lead-time-ms"
    (toString cfg.requiredLeadTimeMs)
  ]
  ++ lib.optionals (cfg.name != null) [ "--name" cfg.name ]
  ++ lib.optionals (cfg.staticDelayMs != null) [
    "--static-delay-ms"
    (toString cfg.staticDelayMs)
  ]
  ++ lib.optionals (cfg.stateDir != null) [ "--state-dir" cfg.stateDir ]
  ++ cfg.extraArgs;
in
{
  options.services.sendspind = {
    enable = mkEnableOption "the sendspind audio player";

    package = mkOption {
      type = types.package;
      default = package.${pkgs.stdenv.hostPlatform.system}.default;
      defaultText = lib.literalExpression "inputs.sendspind.packages.\${pkgs.system}.default";
      description = "The sendspind package to run.";
    };

    name = mkOption {
      type = types.nullOr types.str;
      default = null;
      example = "Living Room";
      description = "Player name advertised to Sendspin servers. The hostname is used when unset.";
    };

    sink = mkOption {
      type = types.str;
      default = "default";
      example = "alsa_output.pci-0000_00_1f.3.analog-stereo";
      description = "sink index, node name, description, or `default`.";
    };

    port = mkOption {
      type = types.port;
      default = 8928;
      description = "TCP port on which to listen for Sendspin connections.";
    };

    pipewireLatencyMs = mkOption {
      type = types.ints.unsigned;
      default = 30;
      description = "Estimated application-to-device latency in milliseconds.";
    };

    staticDelayMs = mkOption {
      type = types.nullOr types.ints.unsigned;
      default = null;
      description = "Optional delay for an external amplifier or speaker, in milliseconds.";
    };

    minBufferMs = mkOption {
      type = types.ints.unsigned;
      default = 100;
      description = "Minimum audio buffer duration in milliseconds.";
    };

    requiredLeadTimeMs = mkOption {
      type = types.ints.unsigned;
      default = 150;
      description = "Required scheduling lead time in milliseconds.";
    };

    stateDir = mkOption {
      type = types.nullOr types.str;
      default = null;
      example = "%h/.local/state/sendspind";
      description = "State directory. XDG_STATE_HOME/sendspind is used when unset.";
    };

    extraArgs = mkOption {
      type = types.listOf types.str;
      default = [ ];
      example = [ "--some-future-option" "value" ];
      description = "Additional command-line arguments passed to sendspind.";
    };

    environment = mkOption {
      type = types.attrsOf types.str;
      default = { RUST_LOG = "sendspind=info"; };
      description = "Environment variables for the systemd user service.";
    };
  };

  config = mkIf cfg.enable {
    home.packages = [ cfg.package ];

    assertions = [
      {
        assertion = cfg.staticDelayMs == null || cfg.staticDelayMs <= 5000;
        message = "services.sendspind.staticDelayMs must be at most 5000";
      }
    ];

    systemd.user.services.sendspind = {
      Unit = {
        Description = "Sendspin daemon";
        After = [ "pipewire.service" "pipewire-pulse.service" "wireplumber.service" ];
        Wants = [ "pipewire.service" "pipewire-pulse.service" "wireplumber.service" ];
      };

      Service = {
        Type = "simple";
        ExecStart = "${cfg.package}/bin/sendspind ${lib.escapeShellArgs args}";
        Restart = "on-failure";
        RestartSec = 2;
        Environment = lib.mapAttrsToList (name: value: "${name}=${value}") cfg.environment;
      };

      Install.WantedBy = [ "default.target" ];
    };
  };
}
