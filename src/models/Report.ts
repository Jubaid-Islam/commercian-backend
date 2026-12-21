import mongoose, { Schema } from 'mongoose';

const reportSchema = new Schema(
  {
    reason: { type: String, required: true },
    reporterSessionId: { type: String, required: true },
    reportedSessionId: { type: String, required: true },
    ipAddress: { type: String, required: true },
    ban: {
      type: String,
      enum: ['ban', 'permanent'],
    },
    expiresAt: { type: Date },
  },
  { timestamps: true, collection: 'reports' }
);

reportSchema.index({ ipAddress: 1, ban: 1 });

export default mongoose.models.Report || mongoose.model('Report', reportSchema);
