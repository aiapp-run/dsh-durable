import assert from 'node:assert/strict';
import test from 'node:test';
import * as rootPkg from '@aiapp-dsh/dsh-durable';
import * as corePkg from '@aiapp-dsh/dsh-durable/core';
import * as harnessPkg from '@aiapp-dsh/dsh-durable/harness';
import * as turnRunnerPkg from '@aiapp-dsh/dsh-durable/turn-runner';
import * as schedulerPkg from '@aiapp-dsh/dsh-durable/scheduler';
import * as observerPkg from '@aiapp-dsh/dsh-durable/observer';
import * as subagentPkg from '@aiapp-dsh/dsh-durable/subagent';
import * as compactionPkg from '@aiapp-dsh/dsh-durable/compaction';
import * as dshAdaptersPkg from '@aiapp-dsh/dsh-durable/dsh-adapters';
import * as sessionStreamPkg from '@aiapp-dsh/dsh-durable/session-stream';
import * as wsProtocolPkg from '@aiapp-dsh/dsh-durable/ws-protocol';
import * as controlPlanePkg from '@aiapp-dsh/dsh-durable/control-plane';
import * as entitiesPkg from '@aiapp-dsh/dsh-durable/entities';
import * as cloudflarePkg from '@aiapp-dsh/dsh-durable/cloudflare';
import * as browserPkg from '@aiapp-dsh/dsh-durable/browser';
import * as nodePkg from '@aiapp-dsh/dsh-durable/node';
import * as distRoot from '../dist/index.js';
import * as distCore from '../dist/core.js';
import * as distHarness from '../dist/harness.js';
import * as distTurnRunner from '../dist/turn-runner.js';
import * as distScheduler from '../dist/scheduler.js';
import * as distObserver from '../dist/observer.js';
import * as distSubagent from '../dist/subagent.js';
import * as distCompaction from '../dist/compaction.js';
import * as distDshAdapters from '../dist/dsh-adapters.js';
import * as distSessionStream from '../dist/session-stream.js';
import * as distWsProtocol from '../dist/ws-protocol.js';
import * as distControlPlane from '../dist/control-plane.js';
import * as distEntities from '../dist/entities.js';
import * as distCloudflare from '../dist/cloudflare.js';
import * as distBrowser from '../dist/browser.js';
import * as distNode from '../dist/node.js';

test('@aiapp-dsh/dsh-durable exports core and runtime subpaths with strict isolation', () => {
  for (const mod of [rootPkg, corePkg, distRoot, distCore]) {
    assert.equal(typeof mod.DurableSessionPersistence, 'function');
    assert.equal(typeof mod.DurablePolicyService, 'function');
    assert.equal(typeof mod.createDurableHarness, 'function');
    assert.equal(typeof mod.createSessionEventStream, 'function');
    assert.equal('createNodeDurableRuntime' in mod, false);
    assert.equal('createDshDurableObjectRuntime' in mod, false);
    assert.equal('acquireBrowserStorageLock' in mod, false);
  }

  for (const mod of [harnessPkg, distHarness]) {
    assert.equal(typeof mod.createDurableHarness, 'function');
  }

  for (const mod of [turnRunnerPkg, distTurnRunner]) {
    assert.equal(typeof mod.createDurableTurnRunner, 'function');
  }

  for (const mod of [schedulerPkg, distScheduler]) {
    assert.equal(typeof mod.createDurableTaskScheduler, 'function');
  }

  for (const mod of [observerPkg, distObserver]) {
    assert.equal(typeof mod.emitDurableTrace, 'function');
    assert.equal(typeof mod.createMultiDurableObserver, 'function');
  }

  for (const mod of [subagentPkg, distSubagent]) {
    assert.equal(typeof mod.createDurableSubagentCoordinator, 'function');
  }

  for (const mod of [compactionPkg, distCompaction]) {
    assert.equal(typeof mod.compactSession, 'function');
    assert.equal(typeof mod.computeActiveSurfaceSeqs, 'function');
  }

  for (const mod of [dshAdaptersPkg, distDshAdapters]) {
    assert.equal(typeof mod.createDshLlmTurnAdapter, 'function');
    assert.equal(typeof mod.createDshToolExecutorAdapter, 'function');
    assert.equal(typeof mod.deriveModelMessagesFromEvents, 'function');
  }

  for (const mod of [sessionStreamPkg, distSessionStream]) {
    assert.equal(typeof mod.createSessionEventStream, 'function');
  }

  for (const mod of [wsProtocolPkg, distWsProtocol]) {
    assert.equal(typeof mod.parseClientWsFrame, 'function');
    assert.equal(typeof mod.parseServerWsFrame, 'function');
  }

  for (const mod of [controlPlanePkg, distControlPlane]) {
    assert.equal(typeof mod.dispatchControlPlaneRequest, 'function');
    assert.equal(typeof mod.isSessionAuthorized, 'function');
  }

  for (const mod of [entitiesPkg, distEntities]) {
    assert.equal(typeof mod.createDurableEntityStore, 'function');
    assert.equal(typeof mod.defineDurableEntity, 'function');
  }

  for (const mod of [cloudflarePkg, distCloudflare]) {
    assert.equal(typeof mod.createDshDurableObjectRuntime, 'function');
    assert.equal(typeof mod.adaptCloudflareDurableStorage, 'function');
    assert.equal(typeof mod.createHibernatableSessionBridge, 'function');
    assert.equal(typeof mod.createDshDurableObjectFetchHandler, 'function');
    assert.equal(typeof mod.createDshDurableObjectController, 'function');
    assert.equal(typeof mod.createDshDurableWorkerRouter, 'function');
  }

  for (const mod of [browserPkg, distBrowser]) {
    assert.equal(typeof mod.acquireBrowserStorageLock, 'function');
    assert.equal(typeof mod.createIndexedDbKvHandle, 'function');
    assert.equal(typeof mod.createDurableSessionClient, 'function');
    assert.equal(typeof mod.createDurableControlPlaneClient, 'function');
    assert.equal(typeof mod.createDurableSseClient, 'function');
  }

  for (const mod of [nodePkg, distNode]) {
    assert.equal(typeof mod.createNodeSqliteHandle, 'function');
    assert.equal(typeof mod.createNodeDurableRuntime, 'function');
    assert.equal(typeof mod.createNodeDurableHttpServer, 'function');
  }
});

test('@aiapp-dsh/dsh-durable/node boots in-memory runtime compatible with root DurableSessionPersistence', async () => {
  const rt = await nodePkg.createNodeDurableRuntime({ filename: ':memory:' });
  try {
    assert.ok(rt.sessionPersistence instanceof rootPkg.DurableSessionPersistence);
  } finally {
    await rt.shutdown();
  }
});
