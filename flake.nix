{
  description = "fuse-mqtt: header-heavy C++20 MQTT client built on Boost.Asio";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};

        fuse-mqtt = pkgs.stdenv.mkDerivation {
          pname = "fuse-mqtt";
          version = "0.1.0";
          src = pkgs.lib.cleanSource ./.;

          nativeBuildInputs = [ pkgs.cmake pkgs.ninja ];
          buildInputs = [ pkgs.boost pkgs.openssl pkgs.fmt pkgs.spdlog ];
          nativeCheckInputs = [ pkgs.catch2_3 pkgs.mosquitto ];

          cmakeFlags = [
            "-DFETCHCONTENT_FULLY_DISCONNECTED=ON"
            "-DFUSE_MQTT_BUILD_APP=ON"
            "-DFUSE_MQTT_ENABLE_TESTING=ON"
          ];

          doCheck = true;
        };
      in {
        packages.default = fuse-mqtt;

        devShells.default = pkgs.mkShell {
          inputsFrom = [ fuse-mqtt ];
          packages = [ pkgs.catch2_3 pkgs.mosquitto pkgs.gbenchmark pkgs.clang-tools pkgs.gdb ];
        };
      });
}
