// Pass the matching @duckdb/duckdb-wasm dist directory and the built side module.
const assert = require('node:assert/strict');
const path = require('node:path');

async function main() {
    const dist = path.resolve(process.argv[2]);
    const extension = path.resolve(process.argv[3]).replaceAll("'", "''");
    const wasm = require(path.join(dist, 'duckdb-node-blocking.cjs'));
    const db = await wasm.createDuckDB({
        base: { mainModule: path.join(dist, 'duckdb-base.wasm'), mainWorker: '' },
    }, new wasm.VoidLogger(), wasm.NODE_RUNTIME);
    await db.instantiate();
    await db.open({ allowUnsignedExtensions: true });
    const connection = db.connect();
    try {
        assert.equal(connection.query('PRAGMA version').get(0).library_version, 'v2.0.1');
        connection.query(`LOAD '${extension}'`);
        const row = connection.query(`SELECT
            soundex('Smith') soundex, unaccent('Ærø') unaccent,
            levenshtein('abc','adc') distance, double_metaphone('Smith')[1] metaphone,
            ngrams([1,2,3],2)[1][2] ngram`).get(0);
        assert.deepEqual([row.soundex, row.unaccent, row.distance, row.metaphone, row.ngram],
                         ['S530', 'AEro', 1n, 'SM0', 2]);
        assert.throws(() => connection.query('SELECT leiden_cpm_list([], .5, 42)'),
                      /leiden_cpm_list.*does not exist/i);
        console.log('WASM smoke passed: existing functions work and Leiden is absent');
    } finally {
        connection.close();
    }
}

main().catch(error => {
    console.error(error);
    process.exitCode = 1;
});
