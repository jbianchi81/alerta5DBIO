import test from 'node:test'
import assert from 'assert'
// process.env.NODE_ENV = "test"
import { Client } from "../app/accessors/sihn_page.js"
import {readFile, writeFile} from 'fs/promises' 


test('sihn_page get one', async(t) => {
    const client = new Client()
    
    const observaciones = await client.getOne({
        estacion_id: 52
    })
    assert.ok(observaciones.length)
    for(const o of observaciones) {
        assert.equal(o.series_id, 52)
        assert.notEqual(o.timestart.toISOString(), "Invalid Date")
        assert.ok(o.valor != null)
        assert.equal(typeof o.valor, "number")
    }
})


test('sihn_page update one', async(t) => {
    const client = new Client()
    
    const observaciones = await client.updateOne({
        estacion_id: 52
    })
    assert.ok(observaciones.length)
    for(const o of observaciones) {
        assert.equal(o.series_id, 52)
        assert.notEqual(o.timestart.toISOString(), "Invalid Date")
        assert.ok(o.valor != null)
        assert.equal(typeof o.valor, "number")
    }
})

test('sihn_page get', async(t) => {
    const client = new Client()
    
    const observaciones = await client.get({
        estacion_id: [1739, 1706, 1708, 85, 52, 1742, 1740]
    })
    assert.ok(observaciones.length)
    for(const o of observaciones) {
        assert.ok(o.series_id != null)
        assert.equal(typeof o.series_id, "number")
        assert.notEqual(o.timestart.toISOString(), "Invalid Date")
        assert.ok(o.valor != null)
        assert.equal(typeof o.valor, "number")
    }
})


test('sihn_page update', async(t) => {
    const client = new Client()
    
    const observaciones = await client.update({
        estacion_id: [1739, 1706, 1708, 85, 52, 1742, 1740]
    })
    assert.ok(observaciones.length)
    for(const o of observaciones) {
        assert.ok(o.series_id != null)
        assert.equal(typeof o.series_id, "number")
        assert.notEqual(o.timestart.toISOString(), "Invalid Date")
        assert.ok(o.valor != null)
        assert.equal(typeof o.valor, "number")
    }
})