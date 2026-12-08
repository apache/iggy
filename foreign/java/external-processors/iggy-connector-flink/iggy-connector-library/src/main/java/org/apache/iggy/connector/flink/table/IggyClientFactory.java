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

package org.apache.iggy.connector.flink.table;

import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.connector.config.IggyConnectionConfig;

import java.io.Serializable;

/**
 * Creates the clients of the table source and sink in place of the TCP clients that {@code IggySource} and
 * {@code IggySink} connect, so that a test can run SQL against a server in memory.
 */
interface IggyClientFactory extends Serializable {

    AsyncIggyTcpClient asyncClient(IggyConnectionConfig connectionConfig);

    IggyTcpClient blockingClient(IggyConnectionConfig connectionConfig);
}
