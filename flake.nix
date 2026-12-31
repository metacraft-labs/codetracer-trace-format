{
  description = "CodeTracer Trace Format - Rust crates for trace types, reading, and writing";

  inputs = {
    codetracer-toolchains.url = "github:metacraft-labs/nix-codetracer-toolchains";
    nixpkgs.follows = "codetracer-toolchains/nixpkgs";

    flake-parts = {
      url = "github:hercules-ci/flake-parts";
      inputs.nixpkgs-lib.follows = "nixpkgs";
    };
  };

  outputs =
    inputs@{
      nixpkgs,
      flake-parts,
      ...
    }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      perSystem =
        { pkgs, system, config, ... }:
        let
          toolchainsPkgs = inputs."codetracer-toolchains".packages.${system};
          fenixPkgs = inputs."codetracer-toolchains".inputs.fenix.packages.${system};
          # Match the pinned native compiler for the declared wasm32 gate.
          rustWithWasm = fenixPkgs.combine [
            toolchainsPkgs.rust-stable
            fenixPkgs.targets.wasm32-unknown-unknown.stable.rust-std
          ];
        in
        {
          # CI selects the same complete locked Rust constructor explicitly.
          packages.ci-rust-profile = rustWithWasm;
          packages.ci-native-clang = pkgs.clang;
          packages.ci-native-gcc = pkgs.stdenv.cc;
          packages.ci-native-zstd = pkgs.zstd;
          packages.ci-cross-reader-python = pkgs.python3;
          packages.ci-cross-reader-just = pkgs.just;
          packages.ci-cross-reader-direnv = (import ./ci/cross-reader-profiles.nix { inherit pkgs; }).direnv;

          devShells.default = pkgs.mkShell {
            packages = [
              # Rust toolchain
              rustWithWasm
              toolchainsPkgs.nim-2_2
              toolchainsPkgs.nimble

              # Native dependencies for crates
              pkgs.clang # native compiler includes the pinned platform headers
              pkgs.capnproto # capnpc for codetracer_trace_format_capnp
              pkgs.pkg-config
              pkgs.zstd # libzstd for zeekstd/zstd-sys

              # Monitored launches require a non-SIP shell on macOS.
              pkgs.bash

              # Required coupled entry gate uses the same declared CI providers.
              config.packages.ci-cross-reader-python
              config.packages.ci-cross-reader-just
              config.packages.ci-cross-reader-direnv

              # Development tools, including the committed portable hook set.
              pkgs.pre-commit
              pkgs.cargo-edit
            ];

            # For zstd-sys to find libzstd
            CC_wasm32_unknown_unknown = "${pkgs.llvmPackages.clang-unwrapped}/bin/clang";
            PKG_CONFIG_PATH = "${pkgs.zstd.dev}/lib/pkgconfig";
          };

          # The cross-build check of codetracer_trace_writer_nim
          # (codetracer_trace_writer_nim/tests/cross_aarch64.sh, `just
          # test-cross-aarch64`): build the crate for aarch64-unknown-linux-gnu
          # on an x86_64 Linux host the way `maturin --zig` builds a recorder
          # wheel, and RUN the result under qemu-user. Its own shell, so the
          # default one does not carry an aarch64 Rust std, zig and qemu.
          # A nested module, so these merge with devShells.default above.
          imports = [ { devShells = pkgs.lib.optionalAttrs (system == "x86_64-linux") {
            cross-aarch64 = let
              aarch64Pkgs = inputs.nixpkgs.legacyPackages.aarch64-linux;
              # The dynamic loader and the libraries an aarch64 Rust test binary
              # links (glibc, libgcc_s), laid out as qemu-user's `-L` sysroot
              # expects them under lib/. Substituted, never built here.
              aarch64Runtime = pkgs.runCommand "aarch64-linux-runtime" { } ''
                mkdir -p $out/lib
                for f in ${aarch64Pkgs.glibc}/lib/* ${aarch64Pkgs.stdenv.cc.cc.lib}/lib/*; do
                  ln -sf "$f" "$out/lib/"
                done
              '';
            in
            pkgs.mkShell {
              packages = [
                (fenixPkgs.combine [
                  toolchainsPkgs.rust-stable
                  fenixPkgs.targets.aarch64-unknown-linux-gnu.stable.rust-std
                ])
                toolchainsPkgs.nim-2_2
                toolchainsPkgs.nimble
                pkgs.zig
                pkgs.qemu-user
                pkgs.zstd # the native ct-print links the host's libzstd
                pkgs.capnproto
                pkgs.bash
              ];
              CTF_AARCH64_RUNTIME = "${aarch64Runtime}";
            };
          } // pkgs.lib.optionalAttrs (system == "aarch64-darwin") {

          # The same check for an Intel Mac wheel built on an Apple-silicon Mac
          # (codetracer_trace_writer_nim/tests/cross_macos_x86_64.sh): the
          # x86_64-apple-darwin Rust std beside the native toolchain; the system
          # clang compiles both CPUs, and Rosetta runs the result.
            cross-macos-x86_64 = pkgs.mkShell {
              packages = [
                (fenixPkgs.combine [
                  toolchainsPkgs.rust-stable
                  fenixPkgs.targets.x86_64-apple-darwin.stable.rust-std
                ])
                toolchainsPkgs.nim-2_2
                toolchainsPkgs.nimble
                pkgs.zstd # the native ct-print links the host's libzstd
                pkgs.capnproto
                pkgs.bash
              ];
            };
          }; } ];
        };
    };
}
