{.used.}

import std/[os, net, tables]
import chronos, testutils/unittests
import libp2p/protocols/kademlia/key_value
import libp2p/protocols/service_discovery/[types, registrar]

static:
  doAssert defined(logosDiscoveryLab)

template withAdmissionMode(mode: string, body: untyped) =
  block:
    let hadMode = existsEnv("LOGOS_DISCOVERY_ADMISSION_MODE")
    let previousMode = getEnv("LOGOS_DISCOVERY_ADMISSION_MODE")
    putEnv("LOGOS_DISCOVERY_ADMISSION_MODE", mode)
    try:
      body
    finally:
      if hadMode:
        putEnv("LOGOS_DISCOVERY_ADMISSION_MODE", previousMode)
      else:
        delEnv("LOGOS_DISCOVERY_ADMISSION_MODE")

suite "Laboratory discovery admission":
  test "standard admission preserves service and IP waiting bounds":
    let
      registrar = Registrar.new()
      service = "/test/admission".hashServiceId()
      ip = parseIpAddress("10.42.0.1")
      now = Moment.now()
    registrar.timestampService[service] = now
    registrar.boundService[service] = now + 900.seconds
    registrar.timestampIp[$ip] = now
    registrar.boundIp[$ip] = now + 900.seconds
    withAdmissionMode("standard"):
      check registrar.waitingTime(ServiceDiscoveryConfig.new(), service, @[ip], now) ==
        900.seconds

  test "immediate admission bypasses all waiting terms and previous bounds":
    let
      registrar = Registrar.new()
      service = "/test/admission".hashServiceId()
      ip = parseIpAddress("10.42.0.1")
      now = Moment.now()
    registrar.timestampService[service] = now
    registrar.boundService[service] = now + 900.seconds
    registrar.timestampIp[$ip] = now
    registrar.boundIp[$ip] = now + 900.seconds
    let config =
      ServiceDiscoveryConfig.new(safetyParam = 1000.0, ipSimCoefficient = 1000.0)
    withAdmissionMode("immediate"):
      check registrar.waitingTime(config, service, @[ip], now) == ZeroDuration
