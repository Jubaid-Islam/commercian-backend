import mongoose, { Schema } from 'mongoose';

const personSchema = new Schema(
  {
    ipAddress: { type: String, required: true, unique: true },
    sessionIds: { type: [String], default: [] },
  },
  { timestamps: true, collection: 'person' }
);

export default mongoose.models.Person || mongoose.model('Person', personSchema);
