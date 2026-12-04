# Native dependency notices

The Windows ACL checks use the MIT-licensed windows-permissions crate. Unix file creation uses tempfile (MIT OR Apache-2.0) and ownership checks use rustix (Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT).

The packaged Rust scheduler uses MIT OR Apache-2.0. Its encrypted database backend uses the SQLCipher Community Edition through rusqlite. When distributing binaries, retain the applicable notices in user-accessible materials. See [SQLCipher's distribution guidance](https://www.zetetic.net/sqlcipher/license/).

The locked sqlcipher-src package declares MIT AND BSD-3-Clause AND blessing AND WTFPL for its source bundle. SQLCipher's native license is reproduced below. SQLite's deliverable code is in the public domain. The Windows and Linux backend links a separately maintained crypto library. The tested OpenSSL 3 build uses Apache-2.0. The consuming application supplies the matching runtime library. [SQLite copyright](https://sqlite.org/copyright.html) and [OpenSSL licensing](https://openssl-library.org/source/license/).

## SQLCipher Community Edition
Copyright (c) 2025, ZETETIC LLC
All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:
    * Redistributions of source code must retain the above copyright
      notice, this list of conditions and the following disclaimer.
    * Redistributions in binary form must reproduce the above copyright
      notice, this list of conditions and the following disclaimer in the
      documentation and/or other materials provided with the distribution.
    * Neither the name of the ZETETIC LLC nor the
      names of its contributors may be used to endorse or promote products
      derived from this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY ZETETIC LLC ''AS IS'' AND ANY
EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL ZETETIC LLC BE LIABLE FOR ANY
DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
(INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
