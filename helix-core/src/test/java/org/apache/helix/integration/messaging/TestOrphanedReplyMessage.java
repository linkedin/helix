package org.apache.helix.integration.messaging;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.helix.Criteria;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.InstanceType;
import org.apache.helix.NotificationContext;
import org.apache.helix.PropertyKey;
import org.apache.helix.TestHelper;
import org.apache.helix.integration.common.ZkStandAloneCMTestBase;
import org.apache.helix.integration.manager.MockParticipantManager;
import org.apache.helix.manager.zk.ZKHelixDataAccessor;
import org.apache.helix.messaging.handling.HelixTaskResult;
import org.apache.helix.messaging.handling.MessageHandler;
import org.apache.helix.messaging.handling.MultiTypeMessageHandlerFactory;
import org.apache.helix.model.Message;
import org.apache.helix.model.Message.MessageState;
import org.apache.helix.model.Message.MessageType;
import org.testng.Assert;
import org.testng.annotations.Test;

/**
 * Reply messages whose callback no longer exists in the receiving process must be removed instead
 * of being kept as UNPROCESSABLE forever.
 */
public class TestOrphanedReplyMessage extends ZkStandAloneCMTestBase {
  private static final String MSG_TYPE = "TestOrphanedReplyMessage";

  @Test
  public void testReplyToRestartedSenderIsRemoved() throws Exception {
    String senderName = _participants[0].getInstanceName();
    String receiverName = _participants[1].getInstanceName();
    BlockingHandlerFactory factory = new BlockingHandlerFactory();
    _participants[1].getMessagingService()
        .registerMessageHandlerFactory(factory.getMessageTypes(), factory);

    Message request = new Message(MSG_TYPE, UUID.randomUUID().toString());
    request.setTgtSessionId("*");
    request.setMsgState(MessageState.NEW);
    Criteria cr = new Criteria();
    cr.setInstanceName(receiverName);
    cr.setRecipientInstanceType(InstanceType.PARTICIPANT);
    cr.setSessionSpecific(false);
    Assert.assertEquals(_participants[0].getMessagingService()
        .send(cr, request, new TestMessagingService.MockAsyncCallback(), 60000), 1);
    Assert.assertTrue(
        factory._handlerStarted.await(TestHelper.WAIT_DURATION, TimeUnit.MILLISECONDS));

    // Stop the sender, which loses its in-memory reply callback, then let the receiver reply.
    _participants[0].syncStop();
    factory._releaseHandler.countDown();

    HelixDataAccessor accessor = new ZKHelixDataAccessor(CLUSTER_NAME, _baseAccessor);
    PropertyKey.Builder keyBuilder = accessor.keyBuilder();
    AtomicReference<String> replyId = new AtomicReference<>();
    Assert.assertTrue(TestHelper.verify(() -> {
      List<Message> messages = accessor.getChildValues(keyBuilder.messages(senderName), true);
      for (Message message : messages) {
        if (MessageType.TASK_REPLY.name().equals(message.getMsgType())
            && receiverName.equals(message.getMsgSrc())) {
          replyId.set(message.getId());
          return true;
        }
      }
      return false;
    }, TestHelper.WAIT_DURATION), "The receiver should reply to the stopped sender.");

    // The restarted sender has no callback for the reply.
    _participants[0] = new MockParticipantManager(ZK_ADDR, CLUSTER_NAME, senderName);
    _participants[0].syncStart();

    Assert.assertTrue(TestHelper.verify(
        () -> accessor.getProperty(keyBuilder.message(senderName, replyId.get())) == null,
        TestHelper.WAIT_DURATION), "The reply should be removed from the restarted sender.");
  }

  @Test
  public void testLeaderControllerRemovesOrphanedReplies() throws Exception {
    HelixDataAccessor accessor = new ZKHelixDataAccessor(CLUSTER_NAME, _baseAccessor);
    PropertyKey.Builder keyBuilder = accessor.keyBuilder();

    // Messages that cannot be processed for other reasons are still kept.
    Message otherMsg = new Message(MSG_TYPE, UUID.randomUUID().toString());
    otherMsg.setTgtSessionId("*");
    otherMsg.setTgtName(InstanceType.CONTROLLER.name());
    otherMsg.setSrcName(_participants[1].getInstanceName());
    otherMsg.setMsgState(MessageState.UNPROCESSABLE);
    PropertyKey otherMsgKey = keyBuilder.controllerMessage(otherMsg.getId());
    accessor.setProperty(otherMsgKey, otherMsg);

    // Replies to requests the current leader never sent, one of them left UNPROCESSABLE by an
    // earlier version.
    Message newReply = createReplyToController();
    Message unprocessableReply = createReplyToController();
    unprocessableReply.setMsgState(MessageState.UNPROCESSABLE);
    PropertyKey newReplyKey = keyBuilder.controllerMessage(newReply.getId());
    PropertyKey unprocessableReplyKey = keyBuilder.controllerMessage(unprocessableReply.getId());
    accessor.setProperty(newReplyKey, newReply);
    accessor.setProperty(unprocessableReplyKey, unprocessableReply);

    Assert.assertTrue(TestHelper.verify(() -> accessor.getProperty(newReplyKey) == null
            && accessor.getProperty(unprocessableReplyKey) == null, TestHelper.WAIT_DURATION),
        "The leader controller should remove replies it has no callback for.");
    Message keptMsg = accessor.getProperty(otherMsgKey);
    Assert.assertNotNull(keptMsg);
    Assert.assertEquals(keptMsg.getMsgState(), MessageState.UNPROCESSABLE);
    accessor.removeProperty(otherMsgKey);
  }

  private Message createReplyToController() {
    Message request = new Message(MSG_TYPE, UUID.randomUUID().toString());
    request.setSrcName(_controller.getInstanceName());
    request.setSrcInstanceType(InstanceType.CONTROLLER);
    request.setCorrelationId(UUID.randomUUID().toString());
    return Message.createReplyMessage(request, _participants[1].getInstanceName(),
        new HashMap<>());
  }

  private static class BlockingHandlerFactory implements MultiTypeMessageHandlerFactory {
    private final CountDownLatch _handlerStarted = new CountDownLatch(1);
    private final CountDownLatch _releaseHandler = new CountDownLatch(1);

    @Override
    public MessageHandler createHandler(Message message, NotificationContext context) {
      return new MessageHandler(message, context) {
        @Override
        public HelixTaskResult handleMessage() throws InterruptedException {
          _handlerStarted.countDown();
          _releaseHandler.await(TestHelper.WAIT_DURATION, TimeUnit.MILLISECONDS);
          HelixTaskResult result = new HelixTaskResult();
          result.setSuccess(true);
          return result;
        }

        @Override
        public void onError(Exception e, ErrorCode code, ErrorType type) {
        }
      };
    }

    @Override
    public List<String> getMessageTypes() {
      return Collections.singletonList(MSG_TYPE);
    }

    @Override
    public void reset() {
    }
  }
}
