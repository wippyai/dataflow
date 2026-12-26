// Runs the state view's own component against a stand-in Host.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import vm from 'node:vm'

const view = readFileSync(new URL('../src/session/views/state.jet', import.meta.url), 'utf8')
const script = view.slice(view.lastIndexOf('<script>') + '<script>'.length, view.lastIndexOf('</script>'))
    .replace('{{ data.dataflow_id }}', 'run-1')

async function open(replies) {
    const listeners = new Map()
    const requests = []
    const window = {
        origin: 'http://localhost',
        initWippyApi: async () => ({
            config: { auth: { token: 'token' } },
            on(topic, listener) {
                listeners.set(topic, listener)
                return () => listeners.delete(topic)
            },
        }),
    }
    let component
    vm.runInNewContext(script, {
        window,
        console: { log() {}, error() {} },
        setTimeout() {},
        document: { addEventListener: (name, run) => name === 'alpine:init' && run() },
        Alpine: { data: (_name, create) => { component = create() } },
        async fetch(url) {
            requests.push(url)
            const nodes = replies.shift()
            if (!nodes) throw new Error('Failed to fetch')
            return { ok: true, json: async () => ({ success: true, dataflow: {}, nodes }) }
        },
    })
    await component.initWippyApi()
    return { component, listeners, requests }
}

test('the state is read once each time the connection is back', async () => {
    const node = { node_id: 'node-1', type: 'func', status: 'completed' }
    const { component, listeners, requests } = await open([null, [node]])
    assert.equal(component.error, 'Failed to fetch')

    await listeners.get('@reconnect')()
    assert.equal(component.error, null)
    assert.equal(component.nodeMap['node-1'].status, 'completed')
    assert.equal(requests.length, 2)
})

test('a failed or cancelled node shows its status icon in place of its type icon', async () => {
    const { component } = await open([[]])
    const icon = status => component.getNodeTypeAndStatus({
        node_id: 'cycle-1', type: 'userspace.dataflow.node.cycle:cycle', status,
    }).iconClass
    assert.equal(icon('failed'), 'ti ti-circle-x')
    assert.equal(icon('cancelled'), 'ti ti-circle-minus')
    assert.equal(icon('running'), 'ti ti-refresh')
    assert.equal(icon('completed'), 'ti ti-refresh')
})

test('a closed view listens to nothing', async () => {
    const { component, listeners } = await open([[]])
    assert.deepEqual([...listeners.keys()].sort(), ['@reconnect', 'dataflow:run-1'])
    component.unsubscribeFromWorkflowEvents()
    assert.equal(listeners.size, 0)
})
