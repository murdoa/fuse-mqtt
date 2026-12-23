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

        # aarch64 cross build. On an x86_64 host the tests run under qemu
        # user-mode emulation (CTest prefixes them with the emulator); the
        # broker they start is the host's mosquitto. stdenv never runs the
        # check phase when cross-compiling, so CTest runs after the build.
        crossAarch64 = pkgs.pkgsCross.aarch64-multiplatform;
        fuse-mqtt-aarch64 = (mkFuseMqtt crossAarch64).overrideAttrs (old: pkgs.lib.optionalAttrs (system == "x86_64-linux") {
          cmakeFlags = old.cmakeFlags ++ [
            "-DFUSE_MQTT_ENABLE_TESTING=ON"
            "-DCMAKE_CROSSCOMPILING_EMULATOR=${pkgs.qemu-user}/bin/qemu-aarch64"
          ];
          buildInputs = (old.buildInputs or [ ]) ++ [ crossAarch64.catch2_3 ];
          nativeBuildInputs = old.nativeBuildInputs ++ [ pkgs.mosquitto pkgs.qemu-user ];
          postBuild = ''
            file tests/fuse_mqtt_tests 2>/dev/null || true
            MOSQUITTO=${pkgs.mosquitto}/bin/mosquitto ctest --output-on-failure
          '';
        });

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

        # Fuzz the codec and the whole client (fed bytes as if from a broker)
        # under ASan and UBSan, starting from the committed corpus.
        fuzz = pkgs.clangStdenv.mkDerivation {
          name = "fuse-mqtt-fuzz";
          src = pkgs.lib.cleanSource ./.;
          nativeBuildInputs = [ pkgs.cmake pkgs.ninja ];
          buildInputs = [ pkgs.boost pkgs.openssl ];
          hardeningDisable = [ "fortify" ]; # conflicts with ASan
          cmakeFlags = [
            "-DCMAKE_BUILD_TYPE=RelWithDebInfo"
            "-DFUSE_MQTT_BUILD_FUZZERS=ON"
            "-DENABLE_SANITIZER_ADDRESS=ON"
            "-DENABLE_SANITIZER_UNDEFINED_BEHAVIOR=ON"
          ];
          doCheck = true;
          checkPhase = ''
            runHook preCheck
            cp -r ../fuzz/corpus corpus && chmod -R u+w corpus
            ./fuzz/fuzz_codec -seed=1 -runs=2000000 corpus/codec
            ./fuzz/fuzz_client -seed=1 -runs=100000 corpus/client
            ./fuzz/fuzz_spool -seed=1 -runs=20000 corpus/spool
            ./fuzz/fuzz_session -seed=1 -runs=500000 corpus/session
            runHook postCheck
          '';
          installPhase = ''
            mkdir -p $out/bin
            cp fuzz/fuzz_codec fuzz/fuzz_client fuzz/fuzz_spool fuzz/fuzz_session $out/bin/
          '';
        };
      in {
        packages.default = fuse-mqtt;
        packages.fuzz = fuzz;
        packages.aarch64 = fuse-mqtt-aarch64;

        checks = {
          inherit fuse-mqtt consumer-find-package consumer-subdirectory fuzz;
        } // pkgs.lib.optionalAttrs (system == "x86_64-linux") {
          aarch64 = fuse-mqtt-aarch64;
        };

        devShells.default = pkgs.mkShell {
          inputsFrom = [ fuse-mqtt ];
          packages = [ pkgs.catch2_3 pkgs.mosquitto pkgs.clang-tools pkgs.gdb ];
        };
      });
}
