{
  description = "Headless Sendspin player for PipeWire";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    fenix = {
      url = "github:nix-community/fenix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = inputs@{ self, flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [ "x86_64-linux" "aarch64-linux" ];

      flake = {
        homeModules.default = import ./nix/home-manager.nix {
          package = self.packages;
        };
        homeModules.sendspind = self.homeModules.default;
      };

      perSystem = { pkgs, system, self', ... }:
        let
          toolchain = inputs.fenix.packages.${system}.latest.toolchain;
          rustPlatform = pkgs.makeRustPlatform {
            cargo = toolchain;
            rustc = toolchain;
          };
        in {
          packages.default = rustPlatform.buildRustPackage {
            pname = "sendspind";
            version = "0.1.0";
            src = ./.;

            cargoLock.lockFile = ./Cargo.lock;

            nativeBuildInputs = [
              pkgs.autoPatchelfHook
              pkgs.makeWrapper
              pkgs.pkg-config
            ];
            buildInputs = [ pkgs.libpulseaudio ];
            postInstall = ''
              wrapProgram $out/bin/sendspind \
                --prefix PATH : ${pkgs.lib.makeBinPath [ pkgs.avahi ]}
            '';

            meta = {
              description = "Headless Sendspin player for PipeWire";
              license = pkgs.lib.licenses.mit;
              mainProgram = "sendspind";
              platforms = pkgs.lib.platforms.linux;
            };
          };

          packages.sendspind = self'.packages.default;

          apps.default = {
            type = "app";
            program = "${self'.packages.default}/bin/sendspind";
          };

          devShells.default = pkgs.mkShell {
            packages = [
              toolchain
              pkgs.rust-analyzer
              pkgs.cargo-edit
              pkgs.pipewire
              pkgs.wireplumber
              pkgs.libpulseaudio
              pkgs.pkg-config
              pkgs.avahi
            ];
            RUST_SRC_PATH = "${toolchain}/lib/rustlib/src/rust/library";
            LD_LIBRARY_PATH = pkgs.lib.makeLibraryPath [ pkgs.libpulseaudio ];
          };
        };
    };
}
