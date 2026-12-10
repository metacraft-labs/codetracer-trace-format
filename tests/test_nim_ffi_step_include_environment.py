"""The Nim FFI compile step must not search an inherited include path.

The Rust workflow's "Build Nim trace writer static library" step compiles the
Nim trace writer against the declared Zstd profile: it passes the profile's
include directory as `--passC:-I<dir>`. That flag alone does not keep an
include directory from the runner's environment out of the compile. GCC (and
Clang) search the directories in `CPATH` after the `-I` directories but before
the system headers, and `C_INCLUDE_PATH`/`CPLUS_INCLUDE_PATH` the same way for
C and C++ only, so a `stdio.h` in an inherited directory shadows the system
one. The step therefore has to clear all three variables before `nim c`.

This test runs the step's own `run:` script, unchanged, under bash. Only the
external tools it calls are stubbed: `nix` answers with a fake declared Zstd
profile, `nimble` does nothing, and `nim` stands in for the Nim compiler by
compiling a probe with the real GCC and Clang, in its inherited environment,
with the `--passC` flags the step gave it. The probe includes <stdio.h> and the
profile's <zstd.h>. Each of the three variables in turn points at a decoy
directory whose `stdio.h` is an `#error`; the compile must never read it and
must find the declared `zstd.h`.

The stubbed `nix build` prints its outputs as `/nix/store/../..<tmp>/...` so
that they pass the step's `/nix/store/*` guard while living in a temporary
directory; that needs `/nix/store` to exist, as it does wherever the dev shell
or the workflow runs.
"""
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / ".github" / "workflows" / "rust.yml"
STEP = "Build Nim trace writer static library"
INCLUDE_VARS = ("CPATH", "C_INCLUDE_PATH", "CPLUS_INCLUDE_PATH")
DECOY_ERROR = "decoy stdio.h from an inherited include path"
PROFILE_MARKER = "DECLARED_PROFILE_ZSTD_H"


def step_script(text, name):
    """Return the `run: |` block of the workflow step called `name`."""
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if line.strip() == f"- name: {name}":
            step_indent = len(line) - len(line.lstrip())
            break
    else:
        raise AssertionError(f"workflow has no step named {name!r}")
    for j in range(i + 1, len(lines)):
        stripped = lines[j].strip()
        indent = len(lines[j]) - len(lines[j].lstrip())
        if stripped and indent <= step_indent:
            raise AssertionError(f"step {name!r} has no `run: |` block")
        if stripped == "run: |":
            run_indent = indent
            break
    else:
        raise AssertionError(f"step {name!r} has no `run: |` block")
    body = []
    for line in lines[j + 1:]:
        if line.strip() and len(line) - len(line.lstrip()) <= run_indent:
            break
        body.append(line)
    return textwrap.dedent("\n".join(body)).strip("\n") + "\n"


def compilers():
    return [c for c in ("gcc", "clang") if shutil.which(c)]


def write_exe(path, text):
    path.write_text(text)
    path.chmod(0o755)


class Fixture:
    """A decoy include directory, a fake declared profile and the stubs."""

    def __init__(self, root):
        self.root = root
        self.decoy = root / "decoy"
        self.decoy.mkdir()
        (self.decoy / "stdio.h").write_text(f"#error {DECOY_ERROR}\n")

        self.profile = root / "profile"
        (self.profile / "dev" / "include").mkdir(parents=True)
        (self.profile / "out" / "lib").mkdir(parents=True)
        (self.profile / "dev" / "include" / "zstd.h").write_text(
            f"#define {PROFILE_MARKER} 1\n")
        # Passes the step's `/nix/store/*` guard and resolves to the fixture.
        # This assumes /nix/store is a real directory two levels below `/`, as
        # on a standard Nix install: if it were a symlink, the `..` components
        # would resolve against its target instead.
        self.store_view = "/nix/store/../.." + str(self.profile)

        self.probe = root / "probe.c"
        self.probe.write_text(textwrap.dedent(f"""\
            #include <stdio.h>
            #include <zstd.h>
            #ifndef {PROFILE_MARKER}
            #error zstd.h is not the declared profile header
            #endif
            int probe(void) {{ return printf("%d", {PROFILE_MARKER}); }}
            """))

        self.bin = root / "bin"
        self.bin.mkdir()
        self.log = root / "compiler.log"
        self.env_dump = root / "compiler.env"
        self.workspace = root / "workspace"
        self.workspace.mkdir()
        self.nim_dir = root / "codetracer-trace-format-nim"
        self.nim_dir.mkdir()
        self.github_env = root / "github_env"
        self.github_env.write_text("")

        write_exe(self.bin / "nix", textwrap.dedent(f"""\
            #!/usr/bin/env bash
            # Stub: answers the step's queries for a fake declared Zstd profile.
            set -euo pipefail
            last=${{@: -1}}
            case "$1" in
              build) case "$last" in
                       *.dev) echo "{self.store_view}/dev" ;;
                       *.out) echo "{self.store_view}/out" ;;
                       *) exit 2 ;;
                     esac ;;
              path-info) echo "drv-$(basename "$last")" ;;
              eval) case "$last" in
                      *.dev.drvPath) echo -n drv-dev ;;
                      *.out.drvPath) echo -n drv-out ;;
                      *) exit 2 ;;
                    esac ;;
              store) [[ $2 == verify ]] ;;
              hash) echo "sha256-stub-$(basename "$last")" ;;
              *) exit 2 ;;
            esac
            """))
        write_exe(self.bin / "nimble", "#!/usr/bin/env bash\nexit 0\n")
        # Stub: compiles the probe as the Nim compiler would compile its
        # generated C, inheriting the step's environment and its --passC flags.
        write_exe(self.bin / "nim", textwrap.dedent(f"""\
            #!/usr/bin/env bash
            set -uo pipefail
            env > "{self.env_dump}"
            passc=()
            for arg in "$@"; do
              case "$arg" in --passC:*) passc+=("${{arg#--passC:}}") ;; esac
            done
            rc=0
            for cc in {" ".join(compilers())}; do
              for lang in c c++; do
                echo "== $cc -x $lang" >> "{self.log}"
                "$cc" -x "$lang" "${{passc[@]}}" -c "{self.probe}" \\
                  -o /dev/null >> "{self.log}" 2>&1 || rc=1
              done
            done
            exit $rc
            """))

    def run_step(self, script, extra_env):
        script_file = self.root / "step.sh"
        script_file.write_text(script)
        env = {k: v for k, v in os.environ.items() if k not in INCLUDE_VARS}
        env.update(
            PATH=f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            GITHUB_WORKSPACE=str(self.workspace),
            GITHUB_SHA="0" * 40,
            GITHUB_ENV=str(self.github_env),
        )
        env.update(extra_env)
        # GitHub's default `run` shell on Linux.
        return subprocess.run(
            ["bash", "--noprofile", "--norc", "-eo", "pipefail", str(script_file)],
            cwd=self.nim_dir, env=env, capture_output=True, text=True,
            timeout=300)


# The step runs only on Linux x64 runners (ci/acquire-native-c-profile.sh
# refuses any other platform), while `just test` also runs on macOS and
# Windows. Elsewhere the test is skipped; on Linux a missing compiler or
# /nix/store stays a failure, so CI there cannot skip it silently.
@unittest.skipUnless(sys.platform.startswith("linux"),
                     "the step runs only on Linux x64 runners")
class NimFfiStepIncludeEnvironment(unittest.TestCase):
    def setUp(self):
        if not compilers():
            self.fail("neither gcc nor clang is on PATH")
        if not Path("/nix/store").is_dir():
            self.fail("/nix/store is absent: run this in the Nix dev shell")
        self.tmp = tempfile.TemporaryDirectory()
        self.fx = Fixture(Path(self.tmp.name))
        self.script = step_script(WORKFLOW.read_text(), STEP)

    def tearDown(self):
        self.tmp.cleanup()

    def test_decoy_is_read_when_inherited(self):
        """Control: an inherited directory does shadow the system header."""
        for cc in compilers():
            for var, lang in (("CPATH", "c"), ("C_INCLUDE_PATH", "c"),
                              ("CPLUS_INCLUDE_PATH", "c++")):
                with self.subTest(cc=cc, var=var):
                    env = {k: v for k, v in os.environ.items()
                           if k not in INCLUDE_VARS}
                    env[var] = str(self.fx.decoy)
                    shadowed = subprocess.run(
                        [cc, "-x", lang, f"-I{self.fx.profile}/dev/include",
                         "-c", str(self.fx.probe), "-o", os.devnull],
                        env=env, capture_output=True, text=True, timeout=120)
                    self.assertNotEqual(shadowed.returncode, 0)
                    self.assertIn(DECOY_ERROR, shadowed.stderr)
                    del env[var]
                    clean = subprocess.run(
                        [cc, "-x", lang, f"-I{self.fx.profile}/dev/include",
                         "-c", str(self.fx.probe), "-o", os.devnull],
                        env=env, capture_output=True, text=True, timeout=120)
                    self.assertEqual(clean.returncode, 0, clean.stderr)

    def test_step_compile_never_reads_an_inherited_include_path(self):
        for var in INCLUDE_VARS:
            with self.subTest(var=var):
                self.fx.log.write_text("")
                result = self.fx.run_step(self.script, {var: str(self.fx.decoy)})
                log = self.fx.log.read_text()
                self.assertNotIn(DECOY_ERROR, log,
                                 f"the compile read a header from inherited {var}")
                self.assertEqual(
                    result.returncode, 0,
                    f"step failed with {var} inherited:\n{result.stderr}\n{log}")
                compiler_env = self.fx.env_dump.read_text().splitlines()
                for name in INCLUDE_VARS:
                    self.assertFalse(
                        any(line.startswith(f"{name}=") for line in compiler_env),
                        f"{name} reaches the Nim compiler's environment")

    def test_step_passes_the_declared_include_directory(self):
        result = self.fx.run_step(self.script, {})
        self.assertEqual(result.returncode, 0,
                         f"{result.stderr}\n{self.fx.log.read_text()}")
        self.assertNotIn("not the declared profile header", self.fx.log.read_text())


if __name__ == "__main__":
    unittest.main()
