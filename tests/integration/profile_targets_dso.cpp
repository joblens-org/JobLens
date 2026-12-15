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

#ifndef PROFILE_TARGETS_DSO_VALUE
#define PROFILE_TARGETS_DSO_VALUE 1
#endif

extern "C" __attribute__((noinline)) int profile_targets_export()
{
    return PROFILE_TARGETS_DSO_VALUE;
}

static __attribute__((noinline, used)) int profile_targets_stripped()
{
    return PROFILE_TARGETS_DSO_VALUE + 1;
}

using TargetFunction = int (*)();
extern "C" TargetFunction profile_targets_choose()
{
    return profile_targets_export;
}
extern "C" int profile_targets_ifunc() __attribute__((ifunc("profile_targets_choose")));
