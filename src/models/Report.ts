import mongoose, { Schema } from 'mongoose';

const reportSchema = new Schema(
  {
    reason: { type: String, required: true },
  },
  { timestamps: true, collection: 'reports' }
);

export default mongoose.models.Report || mongoose.model('Report', reportSchema);
