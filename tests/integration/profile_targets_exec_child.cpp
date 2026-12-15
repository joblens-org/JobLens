/* Copyright 2026 - 2026 wzycc
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License. */

#include <cerrno>
#include <unistd.h>

// Reaching main in this distinct ELF is the positive exec acknowledgement.
// The parent keeps stdin open until it has checked /proc/<pid>/exe and the
// stale target. Use a binary int to distinguish this success from exec errno.
int main()
{
    const int ready = 0;
    ssize_t n;
    do { n = write(STDOUT_FILENO, &ready, sizeof(ready)); } while (n < 0 && errno == EINTR);
    if (n != sizeof(ready)) return 1;
    char done;
    do { n = read(STDIN_FILENO, &done, 1); } while (n < 0 && errno == EINTR);
    return n == 0 ? 0 : 2;
}
