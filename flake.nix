{
  description = "fuse-mqtt: bounded-memory MQTT 3.1.1 client on Boost.Asio";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};

        mkFuseMqtt = p: p.stdenv.mkDerivation {
          pname = "fuse-mqtt";
          version = "1.0.0";
          src = p.lib.cleanSource ./.;

          nativeBuildInputs = [ p.buildPackages.cmake p.buildPackages.ninja ];
          # Header-only: consumers need Boost and OpenSSL too.
          propagatedBuildInputs = [ p.boost p.openssl ];
          nativeCheckInputs = [ p.buildPackages.mosquitto ];
          checkInputs = [ p.catch2_3 ];

          cmakeFlags = [
            "-DFETCHCONTENT_FULLY_DISCONNECTED=ON"
            "-DFUSE_MQTT_BUILD_APP=ON"
            "-DFUSE_MQTT_ENABLE_TESTING=${if p.stdenv.buildPlatform.canExecute p.stdenv.hostPlatform then "ON" else "OFF"}"
          ];

          doCheck = p.stdenv.buildPlatform.canExecute p.stdenv.hostPlatform;
        };

        fuse-mqtt = mkFuseMqtt pkgs;

        # A separate project that uses the installed package via find_package.
        consumer-find-package = pkgs.stdenv.mkDerivation {
          name = "fuse-mqtt-consumer-find-package";
          src = ./examples/consumer;
          nativeBuildInputs = [ pkgs.cmake pkgs.ninja ];
          buildInputs = [ fuse-mqtt ];
        };

        # The same project using a source checkout via add_subdirectory.
        consumer-subdirectory = pkgs.stdenv.mkDerivation {
          name = "fuse-mqtt-consumer-subdirectory";
          src = ./examples/consumer;
          nativeBuildInputs = [ pkgs.cmake pkgs.ninja ];
          buildInputs = [ pkgs.boost pkgs.openssl ];
          cmakeFlags = [ "-DFUSE_MQTT_SOURCE_DIR=${pkgs.lib.cleanSource ./.}" ];
        };
      in {
        packages.default = fuse-mqtt;

        checks = {
          inherit fuse-mqtt consumer-find-package consumer-subdirectory;
        };

        devShells.default = pkgs.mkShell {
          inputsFrom = [ fuse-mqtt ];
          packages = [ pkgs.catch2_3 pkgs.mosquitto pkgs.clang-tools pkgs.gdb ];
        };
      });
}
