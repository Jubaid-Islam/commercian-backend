import mongoose, { Schema } from 'mongoose';

const messageSchema = new Schema(
  {
    id: { type: String, required: true },
    senderSessionId: { type: String, required: true },
    text: { type: String, required: true, maxlength: 1000 },
    sentAt: { type: Number, required: true },
    read: { type: Boolean, default: false },
  },
  { _id: false }
);

const conversationSchema = new Schema(
  {
    participants: { type: [String], required: true },
    participantCategories: {
      type: [
        {
          sessionId: { type: String, required: true },
          category: {
            type: String,
            enum: [
              'Study & Exam',
              'Career & Skill',
              'Communication & English',
              'Ideas & Technology',
              'Program & Planning',
              'Explore & Fun',
            ],
            required: true,
          },
        },
      ],
      default: [],
    },
    active: { type: Boolean, default: true, index: true },
    messages: { type: [messageSchema], default: [] },
  },
  { timestamps: true, collection: 'conversations' }
);

conversationSchema.index({ createdAt: 1 }, { expireAfterSeconds: 86400 });

export default mongoose.models.Conversation ||
  mongoose.model('Conversation', conversationSchema);
