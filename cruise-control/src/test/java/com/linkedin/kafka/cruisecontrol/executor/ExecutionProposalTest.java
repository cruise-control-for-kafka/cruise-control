/*
 * Copyright 2018 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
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
 * limitations under the License.
 */

package com.linkedin.kafka.cruisecontrol.executor;

import com.linkedin.kafka.cruisecontrol.model.ReplicaPlacementInfo;
import java.util.Arrays;
import java.util.Collections;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.Assert;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;


/**
 * Unit test for execution proposals.
 */
public class ExecutionProposalTest {
  public static final TopicPartition TP = new TopicPartition("topic", 0);
  private final ReplicaPlacementInfo _r0 = new ReplicaPlacementInfo(0);
  private final ReplicaPlacementInfo _r1 = new ReplicaPlacementInfo(1);
  private final ReplicaPlacementInfo _r2 = new ReplicaPlacementInfo(2);

  private final ReplicaPlacementInfo _r0d0 = new ReplicaPlacementInfo(0, "tmp0");
  private final ReplicaPlacementInfo _r0d1 = new ReplicaPlacementInfo(0, "tmp1");
  private final ReplicaPlacementInfo _r1d1 = new ReplicaPlacementInfo(1, "tmp1");

  private static final Node NODE_0 = new Node(0, "host0", 100);
  private static final Node NODE_1 = new Node(1, "host1", 200);
  private static final Node NODE_2 = new Node(2, "host2", 300);

  @Test (expected = IllegalArgumentException.class)
  public void testNullNewReplicaList() {
    new ExecutionProposal(TP, 0, _r1, Arrays.asList(_r0, _r1), null);
  }

  @Test (expected = IllegalArgumentException.class)
  public void testEmptyNewReplicaList() {
    new ExecutionProposal(TP, 0, _r1, Arrays.asList(_r0, _r1), Collections.emptyList());
  }

  @Test (expected = IllegalArgumentException.class)
  public void testDuplicateReplicaInNewReplicaList() {
    new ExecutionProposal(TP, 0, _r1, Arrays.asList(_r0, _r1), Arrays.asList(_r2, _r2));
  }

  @Test (expected = IllegalArgumentException.class)
  public void testOldLeaderMissingFromOldReplicas() {
    new ExecutionProposal(TP, 0, _r2, Arrays.asList(_r0, _r1), Arrays.asList(_r1, _r2));
  }

  @Test
  public void testIntraBrokerReplicaMovements() {
    ExecutionProposal p = new ExecutionProposal(TP, 0, _r0d0, Arrays.asList(_r0d0, _r1d1), Arrays.asList(_r0d1, _r1d1));
    Assert.assertEquals(1, p.replicasToMoveBetweenDisksByBroker().size());
  }

  @Test
  public void testLeaderActionComparesBrokersRatherThanLogdirs() {
    // The leader moves between disks of the same broker.
    assertFalse(new ExecutionProposal(TP, 0, _r0d0, Arrays.asList(_r0d0, _r1d1), Arrays.asList(_r0d1, _r1d1)).hasLeaderAction());
    // The leader moves to another broker.
    assertTrue(new ExecutionProposal(TP, 0, _r0d0, Arrays.asList(_r0d0, _r1d1), Arrays.asList(_r1d1, _r0d0)).hasLeaderAction());
  }

  @Test (expected = IllegalArgumentException.class)
  public void testMingleReplicaMovements() {
    new ExecutionProposal(TP, 0, _r0d0, Arrays.asList(_r0d0, _r1), Arrays.asList(_r0d1, _r2));
  }

  @Test
  public void testAreAllReplicasInSync() {
    // Verify: If isr is the same as replicas, all replicas are in-sync
    Node[] replicas = new Node[2];
    replicas[0] = NODE_0;
    replicas[1] = NODE_1;

    Node[] isr = new Node[2];
    isr[0] = NODE_0;
    isr[1] = NODE_1;
    PartitionInfo partitionInfo = new PartitionInfo(TP.topic(), TP.partition(), NODE_1, replicas, isr);
    assertTrue(ExecutionProposal.areAllReplicasInSync(partitionInfo));

    // Verify: If isr is smaller than replicas, not all replicas are in-sync
    Node[] smallIsr = new Node[1];
    smallIsr[0] = NODE_0;
    partitionInfo = new PartitionInfo(TP.topic(), TP.partition(), NODE_1, replicas, smallIsr);
    assertFalse(ExecutionProposal.areAllReplicasInSync(partitionInfo));

    // Verify: If isr is greater than replicas, all replicas are in-sync
    Node[] greaterIsr = new Node[3];
    greaterIsr[0] = NODE_0;
    greaterIsr[1] = NODE_1;
    greaterIsr[2] = NODE_2;
    partitionInfo = new PartitionInfo(TP.topic(), TP.partition(), NODE_1, replicas, greaterIsr);
    assertTrue(ExecutionProposal.areAllReplicasInSync(partitionInfo));

    // Verify: If isr has the same size as replicas, but replicas are not same as in-sync replicas, then not all replicas are in-sync.
    Node[] isrWithDifferentBrokerIds = new Node[2];
    isrWithDifferentBrokerIds[0] = NODE_0;
    isrWithDifferentBrokerIds[1] = NODE_2;
    partitionInfo = new PartitionInfo(TP.topic(), TP.partition(), NODE_1, replicas, isrWithDifferentBrokerIds);
    assertFalse(ExecutionProposal.areAllReplicasInSync(partitionInfo));
  }
}
