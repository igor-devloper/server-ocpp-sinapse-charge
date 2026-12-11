import { PrismaPg } from "@prisma/adapter-pg";
import dotenv from "dotenv";
import { PrismaClient } from "./generated/prisma/client.js";

// Local development shares the same database and internal secret as Next.js.
dotenv.config({ path: "../sinapse-charge/.env" });

const adapter = new PrismaPg({ connectionString: process.env.DATABASE_URL! });
export const prisma = new PrismaClient({ adapter });
