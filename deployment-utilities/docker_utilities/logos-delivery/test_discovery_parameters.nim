{.used.}

import std/[net, os, tables]
import chronos, results, testutils/unittests
import libp2p/peerid
import libp2p/protocols/kademlia/key_value
import libp2p/protocols/service_discovery/[advertisement_cache, registrar, types]

proc cachedGeneric(
    registrar: Registrar, service: ServiceId, ip: IpAddress, now: Moment
) =
  let peer = PeerId.init("16Uiu2HAmDxaG4mkpvGPxzoMmAmaBMF3NicrpM9FFS3ZG7tZuMviT").get()
  registrar.ads.put(service, peer, Advertisement(), @[ip], now)

suite "Discovery admission parameters":
  test "compiled defaults match the selected image variant":
    let config = ServiceDiscoveryConfig.new()
    case getEnv("DISCOVERY_PARAMETERS", "original")
    of "zero":
      check config.safetyParam == 0.0
      check config.ipSimCoefficient == 0.0
    of "original":
      check config.safetyParam == 1e-7
      check config.ipSimCoefficient == 1.0
    else:
      check false

  test "zero parameters remove IP similarity waiting for a new service":
    let
      registrar = Registrar.new()
      generic = "/test/generic".hashServiceId()
      rare = "/test/rare".hashServiceId()
      ip = parseIpAddress("10.42.0.1")
      now = Moment.now()
    registrar.cachedGeneric(generic, ip, now)
    let
      original = ServiceDiscoveryConfig.new(safetyParam = 1e-7, ipSimCoefficient = 1.0)
      zero = ServiceDiscoveryConfig.new(safetyParam = 0.0, ipSimCoefficient = 0.0)
      selectedWait =
        registrar.waitingTime(ServiceDiscoveryConfig.new(), rare, @[ip], now)
    check registrar.waitingTime(original, rare, @[ip], now) > ZeroDuration
    check registrar.waitingTime(zero, rare, @[ip], now) == ZeroDuration
    if getEnv("DISCOVERY_PARAMETERS", "original") == "zero":
      check selectedWait == ZeroDuration
    else:
      check selectedWait > ZeroDuration

  test "service popularity waiting remains active with zero parameters":
    let
      registrar = Registrar.new()
      service = "/test/popular".hashServiceId()
      ip = parseIpAddress("10.42.0.1")
      now = Moment.now()
      zero = ServiceDiscoveryConfig.new(safetyParam = 0.0, ipSimCoefficient = 0.0)
    registrar.cachedGeneric(service, ip, now)
    check registrar.waitingTime(zero, service, @[ip], now) > ZeroDuration

  test "the safety term is evaluated rather than bypassing the formula":
    let
      registrar = Registrar.new()
      service = "/test/safety".hashServiceId()
      config = ServiceDiscoveryConfig.new(safetyParam = 1.0, ipSimCoefficient = 0.0)
    check registrar.waitingTime(config, service, @[], Moment.now()) == 900.seconds

  test "previous service waiting bounds remain active with zero parameters":
    let
      registrar = Registrar.new()
      service = "/test/service-bound".hashServiceId()
      now = Moment.now()
      zero = ServiceDiscoveryConfig.new(safetyParam = 0.0, ipSimCoefficient = 0.0)
    registrar.timestampService[service] = now
    registrar.boundService[service] = now + 900.seconds
    check registrar.waitingTime(zero, service, @[], now) == 900.seconds

  test "previous IP waiting bounds remain active with zero parameters":
    let
      registrar = Registrar.new()
      service = "/test/ip-bound".hashServiceId()
      ip = parseIpAddress("10.42.0.1")
      now = Moment.now()
      zero = ServiceDiscoveryConfig.new(safetyParam = 0.0, ipSimCoefficient = 0.0)
    registrar.timestampIp[$ip] = now
    registrar.boundIp[$ip] = now + 900.seconds
    check registrar.waitingTime(zero, service, @[ip], now) == 900.seconds
