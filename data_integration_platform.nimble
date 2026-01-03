# Package

version       = "0.0.8"
author        = "GodsGolemInc"
description   = "Data Integration Platform - Hexagonal Architecture based data aggregation system"
license       = "MIT"
srcDir        = "src"
bin           = @["main"]
binDir        = "bin"

# Dependencies

requires "nim >= 2.0.0"
requires "jester >= 0.6.0"
requires "tiny_sqlite"
