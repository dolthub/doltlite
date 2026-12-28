# Homebrew formula for doltlite. Held in this repo as the source-of-truth
# copy until the project clears homebrew-core's notability threshold for
# new third-party submissions (≥30 forks, ≥30 watchers, ≥75 stars).
# release.yml rewrites url/sha256 on each tag so this tracks the latest
# release rather than a pinned pre-freeze tarball.
class Doltlite < Formula
  desc "SQLite fork with Git-style version control via prolly trees"
  homepage "https://github.com/dolthub/doltlite"
  url "https://github.com/dolthub/doltlite/releases/download/v0.51.20/doltlite-autoconf-0.51.20.tar.gz"
  sha256 "9131e383334f77826360ee1d13754e67bb1bb849c12d5e66ba5b31782dfd54a7"
  # Composite, and both halves are real: the DoltLite extensions are
  # Apache-2.0, the SQLite code they are built on is public domain. Stating
  # only the first would misdescribe the tarball this formula builds.
  license all_of: ["Apache-2.0", :public_domain]
  head "https://github.com/dolthub/doltlite.git", branch: "master"

  livecheck do
    url :stable
    strategy :github_latest
  end

  uses_from_macos "zlib"

  # Frozen v12 reader library for `doltlite-migrate` (v12 -> v13+).
  # Installed into libexec/doltlite/ so it stays off the system loader path.
  on_macos do
    on_arm do
      resource "libdoltlite-v12" do
        url "https://github.com/dolthub/doltlite/releases/download/v0.51.20/doltlite-lib-osx-arm64-0.51.20.zip"
        sha256 "4d53a506b4bc09322c0289152b976e752dbf006b344915bc33346b62c1edb553"
      end
    end
  end

  on_linux do
    on_intel do
      resource "libdoltlite-v12" do
        url "https://github.com/dolthub/doltlite/releases/download/v0.51.20/doltlite-lib-linux-x64-0.51.20.zip"
        sha256 "2304826ed93276f5e2e149f5f92a21c53e943f0c565e3bfa147edf89a44a"
      end
    end
    on_arm do
      resource "libdoltlite-v12" do
        url "https://github.com/dolthub/doltlite/releases/download/v0.51.20/doltlite-lib-linux-arm64-0.51.20.zip"
        sha256 "02f08713a333dde128e90deb7f96f0037f2af3c68abe374e9614a8e6f6388b25"
      end
    end
  end

  def install
    mkdir "build" do
      system "../configure"
      system "make", "doltlite", "doltlite-remotesrv", "doltlite-migrate", "doltlite-lib"
      bin.install "doltlite", "doltlite-remotesrv", "doltlite-migrate"
      # Install the embedding header as doltlite.h only. We do NOT
      # ship sqlite3.h: spoofing the canonical SQLite header path
      # collides with the system's sqlite3 packages on the same
      # machine. doltlite.h is the same generated SQLite amalgamation
      # header under our name. doltlite_remotesrv.h declares the
      # in-process remote-server API (doltliteServeAsync et al.).
      include.install "sqlite3.h" => "doltlite.h"
      include.install "#{buildpath}/src/doltlite_remotesrv.h"
      lib.install "libdoltlite.a"
      if OS.mac?
        lib.install "libdoltlite.dylib"
      else
        lib.install "libdoltlite.so" => "libdoltlite.so.0"
        lib.install_symlink "libdoltlite.so.0" => "libdoltlite.so"
      end
    end

    if resources.any? { |r| r.name == "libdoltlite-v12" }
      resource("libdoltlite-v12").stage do
        lib_ext = OS.mac? ? "dylib" : "so"
        src = Dir["**/libdoltlite.#{lib_ext}"].first
        dst = libexec/"doltlite/libdoltlite-v12.#{lib_ext}"
        (libexec/"doltlite").install src => "libdoltlite-v12.#{lib_ext}"
        if OS.mac?
          system "install_name_tool", "-id", "libdoltlite-v12.dylib", dst
          system "codesign", "-s", "-", "--force", dst
        end
      end
    end
  end

  test do
    assert_match version.to_s,
                 shell_output("#{bin}/doltlite :memory: 'SELECT dolt_version();'")
    assert_match "--old-lib", shell_output("#{bin}/doltlite-migrate --help")
    (testpath/"hello.c").write <<~EOS
      #include <stdio.h>
      #include "doltlite.h"
      int main(void) {
        sqlite3 *db;
        if (sqlite3_open(":memory:", &db) != SQLITE_OK) return 1;
        sqlite3_close(db);
        printf("ok\\n");
        return 0;
      }
    EOS
    system ENV.cc, "hello.c", "-I#{include}", "-L#{lib}", "-ldoltlite",
                   "-o", "hello"
    assert_equal "ok", shell_output("./hello").chomp
  end
end
