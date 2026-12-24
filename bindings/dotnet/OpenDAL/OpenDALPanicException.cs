/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

namespace OpenDAL;

/// <summary>
/// Exception thrown when native code panics, which indicates a bug instead of a
/// storage error.
/// </summary>
/// <remarks>
/// <see cref="OpenDALException.Code"/> is <see cref="ErrorCode.Unexpected"/>.
/// Dispose the operator and its streams and create new ones before continuing.
/// Check the state of storage before retrying, since the failed operation may
/// have already made changes. A stream that hit a panic throws this exception
/// for later native calls too, except when aborting a write.
/// </remarks>
public sealed class OpenDALPanicException : OpenDALException
{
    /// <summary>
    /// Native error code for a panic. It is not part of <see cref="ErrorCode"/>.
    /// </summary>
    internal const int NativeCode = -1;

    internal OpenDALPanicException(OpenDALError error) : base(error)
    {
    }
}
