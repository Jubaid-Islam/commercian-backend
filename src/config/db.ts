import mongoose from 'mongoose';

type PersonDocument = {
  _id: mongoose.Types.ObjectId;
  ipAddress: string;
  sessionId?: string;
  sessionIds?: string[];
};

export default async function connectDB() {
  const uri = process.env.MONGO_URI;
  if (!uri) throw new Error('MONGO_URI is missing');

  await mongoose.connect(uri);
  const database = mongoose.connection.db;
  if (!database) throw new Error('MongoDB database is unavailable');

  const legacyBanCollection = await database
    .listCollections({ name: 'bans' }, { nameOnly: true })
    .toArray();
  if (legacyBanCollection.length > 0) {
    await database.dropCollection('bans');
  }

  await database.collection('person').updateMany(
    {},
    { $unset: { deviceId: '' } }
  );
  await database.collection('reports').updateMany(
    {},
    { $unset: { deviceId: '' } }
  );

  const personCollection = database.collection<PersonDocument>('person');
  const personIndexes = await personCollection.listIndexes().toArray();
  if (personIndexes.some((index) => index.name === 'sessionId_1')) {
    await personCollection.dropIndex('sessionId_1');
  }

  const people = await personCollection
    .find({}, { projection: { _id: 1, ipAddress: 1, sessionId: 1, sessionIds: 1 } })
    .sort({ createdAt: -1 })
    .toArray();
  const mergedByIp = new Map<
    string,
    { sessionIds: Set<string>; keepId: mongoose.Types.ObjectId }
  >();
  const duplicateIds: mongoose.Types.ObjectId[] = [];
  for (const person of people) {
    const existing = mergedByIp.get(person.ipAddress);
    const sessionIds = new Set<string>(person.sessionIds ?? []);
    if (person.sessionId) sessionIds.add(person.sessionId);

    if (existing) {
      for (const sessionId of sessionIds) existing.sessionIds.add(sessionId);
      duplicateIds.push(person._id);
    } else {
      mergedByIp.set(person.ipAddress, {
        sessionIds,
        keepId: person._id,
      });
    }
  }

  for (const [ipAddress, merged] of mergedByIp) {
    await personCollection.updateOne(
      { _id: merged.keepId },
      {
        $set: {
          ipAddress,
          sessionIds: [...merged.sessionIds],
        },
        $unset: { sessionId: '' },
      }
    );
  }
  if (duplicateIds.length > 0) {
    await personCollection.deleteMany({ _id: { $in: duplicateIds } });
  }

  if (personIndexes.some((index) => index.name === 'ipAddress_1')) {
    await personCollection.dropIndex('ipAddress_1');
  }
  await personCollection.createIndex({ ipAddress: 1 }, { unique: true });

  console.log('MongoDB connected');
}
