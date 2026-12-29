// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

namespace Apache.Iggy.Exceptions;

/// <summary>
///     Exception thrown when the provided TLS certificate path is invalid.
/// </summary>
public class InvalidCertificatePathException : Exception
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="InvalidCertificatePathException" /> class.
    /// </summary>
    /// <param name="tlsCertificatePath">Certificate path</param>
    public InvalidCertificatePathException(string tlsCertificatePath) : base(
        $"Invalid TLS certificate path: {tlsCertificatePath}")
    {
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="InvalidCertificatePathException" /> class with details.
    /// </summary>
    /// <param name="tlsCertificatePath">Certificate path</param>
    /// <param name="detail">Failure detail</param>
    /// <param name="innerException">Underlying cryptographic exception, if any</param>
    public InvalidCertificatePathException(string tlsCertificatePath, string detail, Exception? innerException = null)
        : base($"Invalid TLS certificate path '{tlsCertificatePath}': {detail}", innerException)
    {
    }
}
