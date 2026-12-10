{.used.}

import std/[sets, sequtils]
import chronos, results, testutils/unittests
import libp2p/protocols/kademlia
import libp2p/protocols/service_discovery/types
import libp2p/protocols/service_discovery as libdisco
import libp2p/protocols/service_discovery/routing_table_manager
import
  logos_delivery/waku/discovery/[service_discovery, waku_kademlia],
  logos_delivery/waku/node/peer_manager/peer_manager,
  ../waku_kademlia/utils,
  ../testlib/testasync

suite "Discovery startup and connection budgets":
  test "peer manager honors the explicit budgets passed by the node builder":
    let switch = newTestSwitch()
    let manager = PeerManager.new(
      switch,
      maxConnections = 100,
      maxRelayPeers = Opt.some(20),
      maxServicePeers = Opt.some(80),
    )
    check:
      manager.maxRelayPeers == 20
      manager.maxServicePeers == 80

  test "ratio remains the fallback when explicit budgets are absent":
    let manager = PeerManager.new(
      newTestSwitch(), maxConnections = 100, relayServiceRatio = "30:70"
    )
    check:
      manager.maxRelayPeers == 30
      manager.maxServicePeers == 70

  asyncTest "advertisement waits for DHT bootstrap before selecting registrars":
    let switch = newTestSwitch()
    let kad = newTestKademlia(
      switch,
      randomLookupInterval = ZeroDuration,
      serviceLookupInterval = ZeroDuration,
      xprPublishing = false,
    )
    await switch.start()
    await kad.start()
    await kad.protocol.waitBootstrap()
    defer:
      await kad.stop()
      await switch.stop()

    let heldBootstrap = Future[void].init("held discovery bootstrap")
    kad.protocol.bootstrapFut = heldBootstrap
    let backend = ServicePeerDiscovery.create(kad)
    let advertising = StartAdvertising.request(
      backend.brokerCtx, key = "service:/test/bootstrap-order", data = @[]
    )
    await sleepAsync(20.milliseconds)
    check:
      not advertising.finished()
      kad.protocol.services.len == 0

    heldBootstrap.complete()
    let advertised = await advertising
    check:
      advertised.isOk()
      ServiceInfo(id: "/test/bootstrap-order", data: Opt.some(newSeq[byte]())) in
        kad.protocol.services

  asyncTest "service-table bootstrap fills registration slots at newly learned registrars":
    let switches = (0 ..< 4).mapIt(newTestSwitch())
    let nodes = switches.mapIt(
      newTestKademlia(
        it,
        randomLookupInterval = ZeroDuration,
        serviceLookupInterval = ZeroDuration,
        xprPublishing = false,
      )
    )
    for node in nodes:
      node.protocol.config.disableBootstrapping = true
      # These independent loopback switches share one IP in this fixture.
      node.protocol.config.limits.maxPeersPerIp = 10
      node.protocol.config.limits.maxPeersPerIpPerBucket = 10
    for switch in switches:
      await switch.start()
    for node in nodes:
      await node.start()
    defer:
      for node in nodes:
        await node.stop()
      for switch in switches:
        await switch.stop()

    let publisher = nodes[0].protocol
    let service =
      ServiceInfo(id: "/test/bootstrap-placement", data: Opt.none(seq[byte]))
    let sid = service.id.hashServiceId()
    let advertiser = switches[0].peerInfo.peerId
    publisher.updatePeers(@[switches[1].peerInfo])
    check libdisco.startAdvertising(publisher, service).isOk()
    checkUntilTimeout:
      nodes[1].protocol.registrar.ads.contains(sid, advertiser)

    for i in 2 .. 3:
      check publisher.insertPeer(sid, switches[i].peerInfo)
      check not nodes[i].protocol.registrar.ads.contains(sid, advertiser)
    await publisher.bootstrapServiceTable(sid)
    checkUntilTimeout:
      nodes[2].protocol.registrar.ads.contains(sid, advertiser)
      nodes[3].protocol.registrar.ads.contains(sid, advertiser)
