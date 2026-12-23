/*
 * Copyright 2026 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
 */

package com.linkedin.kafka.cruisecontrol;

import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlServletApp.WebServerSslContextFactory;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.net.ssl.SSLParameters;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertNull;

public class WebServerSslContextFactoryTest {

  @Test
  public void testNamedGroupsAppliedToSslParameters() {
    List<String> namedGroups = Arrays.asList("x25519", "secp256r1", "X25519MLKEM768");
    WebServerSslContextFactory factory = new WebServerSslContextFactory(namedGroups);

    SSLParameters params = factory.customize(new SSLParameters());

    assertArrayEquals(namedGroups.toArray(new String[0]), params.getNamedGroups());
  }

  @Test
  public void testNullNamedGroupsLeavesSslParametersUnchanged() {
    WebServerSslContextFactory factory = new WebServerSslContextFactory(null);

    SSLParameters params = factory.customize(new SSLParameters());

    assertNull(params.getNamedGroups());
  }

  @Test
  public void testEmptyNamedGroupsLeavesSslParametersUnchanged() {
    WebServerSslContextFactory factory = new WebServerSslContextFactory(Collections.emptyList());

    SSLParameters params = factory.customize(new SSLParameters());

    assertNull(params.getNamedGroups());
  }
}
