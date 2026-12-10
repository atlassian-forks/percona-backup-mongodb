const fs = require('fs');
const path = require('path');
const root = process.env.PBM_BENCHMARK_DIR;
const collections = Number(process.env.COLLECTIONS);
const entries = Number(process.env.ENTRIES);
const rows = Math.ceil(entries / collections);
const admin = db.getSiblingDB('admin');
const bench = db.getSiblingDB('bench');
const localOplog = db.getSiblingDB('local').oplog.rs;
const tip = () => localOplog.find().sort({$natural: -1}).limit(1).next().ts;
const worked = result => {
    assert.equal(result.ok ?? Number(result.acknowledged), 1, EJSON.stringify(result));
    return result;
};
const timestamp = ts => ({T: ts.getHighBitsUnsigned(), I: ts.getLowBitsUnsigned()});

for (let n = 0; n < collections; n++) {
    worked(bench.createCollection('items' + n));
    worked(bench['items' + n].insertOne({_id: -1}));
}
worked(admin.runCommand({fsync: 1}));
const anchor = tip();
let result = worked(admin.runCommand({
    aggregate: 1, pipeline: [{$backupCursor: {}}], cursor: {batchSize: 1000}
}));
const [meta, ...files] = result.cursor.firstBatch;
while (!result.cursor.id.isZero()) {
    result = worked(admin.runCommand({
        getMore: result.cursor.id, collection: '$cmd.aggregate', batchSize: 1000
    }));
    if (result.cursor.nextBatch.length === 0) break;
    files.push(...result.cursor.nextBatch);
}
for (const file of files) {
    const dest = path.join(root, 'snapshot', path.relative(meta.metadata.dbpath, file.filename));
    fs.mkdirSync(path.dirname(dest), {recursive: true});
    fs.copyFileSync(file.filename, dest);
}
if (!result.cursor.id.isZero()) {
    worked(admin.runCommand({
        killCursors: '$cmd.aggregate', cursors: [result.cursor.id]
    }));
}

// Generate real independent insert entries, interleaving namespaces across batches.
const payload = '0123456789abcdef'.repeat(16);
for (let offset = 0; offset < rows; offset += 256) {
    for (let n = 0; n < collections; n++) {
        const docs = [];
        const count = Math.floor(entries / collections) + Number(n < entries % collections);
        for (let id = offset; id < Math.min(count, offset + 256); id++) {
            docs.push({_id: id, payload});
        }
        if (docs.length) worked(bench['items' + n].insertMany(docs));
    }
}
const target = tip();
const query = {ts: {$gt: anchor, $lte: target}};
assert.equal(entries, localOplog.countDocuments({...query, op: 'i', ns: /^bench\./}));
fs.writeFileSync(path.join(root, 'query.json'), EJSON.stringify(query));
const fixture = {Anchor: timestamp(anchor), Target: timestamp(target), Collections: collections, Entries: entries};
fs.writeFileSync(path.join(root, 'fixture.json'), JSON.stringify(fixture));
print(JSON.stringify(fixture));
