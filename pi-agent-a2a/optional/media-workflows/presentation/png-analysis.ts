import { readFile } from "node:fs/promises";
import { inflateSync } from "node:zlib";

export interface PngAnalysis {
	width: number;
	height: number;
	bitDepth: number;
	colorType: number;
	entropy: number;
	variance: number;
	mean: number;
	nonblank: boolean;
}

export async function analyzePng(filePath: string): Promise<PngAnalysis> {
	return analyzePngBytes(await readFile(filePath));
}

export function analyzePngBytes(bytes: Buffer): PngAnalysis {
	if (bytes.length < 33 || !bytes.subarray(0, 8).equals(Buffer.from("89504e470d0a1a0a", "hex"))) throw new Error("Invalid PNG signature");
	const width = bytes.readUInt32BE(16);
	const height = bytes.readUInt32BE(20);
	const bitDepth = bytes[24]!;
	const colorType = bytes[25]!;
	const interlace = bytes[28]!;
	if (width <= 0 || height <= 0 || bitDepth !== 8 || interlace !== 0) throw new Error("PNG QA supports non-interlaced 8-bit images only");
	const channels = ({ 0: 1, 2: 3, 3: 1, 4: 2, 6: 4 } as Record<number, number | undefined>)[colorType];
	if (!channels) throw new Error(`Unsupported PNG color type ${colorType}`);
	let offset = 8;
	const idat: Buffer[] = [];
	let palette: Buffer | undefined;
	while (offset + 12 <= bytes.length) {
		const length = bytes.readUInt32BE(offset);
		const type = bytes.subarray(offset + 4, offset + 8).toString("ascii");
		const data = bytes.subarray(offset + 8, offset + 8 + length);
		if (type === "IDAT") idat.push(data);
		else if (type === "PLTE") palette = data;
		offset += length + 12;
		if (type === "IEND") break;
	}
	if (!idat.length) throw new Error("PNG has no IDAT payload");
	const packed = inflateSync(Buffer.concat(idat));
	const stride = width * channels;
	if (packed.length < (stride + 1) * height) throw new Error("PNG pixel payload is truncated");
	const row = Buffer.alloc(stride);
	const previous = Buffer.alloc(stride);
	const histogram = new Uint32Array(256);
	let sum = 0;
	let sumSquares = 0;
	let samples = 0;
	let packedOffset = 0;
	for (let y = 0; y < height; y += 1) {
		const filter = packed[packedOffset++]!;
		for (let x = 0; x < stride; x += 1) {
			const raw = packed[packedOffset++]!;
			const left = x >= channels ? row[x - channels]! : 0;
			const up = previous[x]!;
			const upperLeft = x >= channels ? previous[x - channels]! : 0;
			row[x] = unfilter(filter, raw, left, up, upperLeft);
		}
		for (let x = 0; x < width; x += 1) {
			const pixel = x * channels;
			let luminance: number;
			if (colorType === 0 || colorType === 4) luminance = row[pixel]!;
			else if (colorType === 3) {
				const paletteOffset = row[pixel]! * 3;
				if (!palette || paletteOffset + 2 >= palette.length) throw new Error("PNG palette index is invalid");
				luminance = Math.round(0.2126 * palette[paletteOffset]! + 0.7152 * palette[paletteOffset + 1]! + 0.0722 * palette[paletteOffset + 2]!);
			} else luminance = Math.round(0.2126 * row[pixel]! + 0.7152 * row[pixel + 1]! + 0.0722 * row[pixel + 2]!);
			histogram[luminance] = histogram[luminance]! + 1;
			sum += luminance;
			sumSquares += luminance * luminance;
			samples += 1;
		}
		previous.set(row);
	}
	const mean = sum / samples;
	const variance = Math.max(0, sumSquares / samples - mean * mean);
	let entropy = 0;
	for (const count of histogram) {
		if (!count) continue;
		const probability = count / samples;
		entropy -= probability * Math.log2(probability);
	}
	return { width, height, bitDepth, colorType, entropy, variance, mean, nonblank: variance >= 1 && entropy >= 0.08 };
}

function unfilter(filter: number, value: number, left: number, up: number, upperLeft: number): number {
	switch (filter) {
		case 0: return value;
		case 1: return (value + left) & 0xff;
		case 2: return (value + up) & 0xff;
		case 3: return (value + Math.floor((left + up) / 2)) & 0xff;
		case 4: return (value + paeth(left, up, upperLeft)) & 0xff;
		default: throw new Error(`Unsupported PNG filter ${filter}`);
	}
}

function paeth(left: number, up: number, upperLeft: number): number {
	const estimate = left + up - upperLeft;
	const leftDistance = Math.abs(estimate - left);
	const upDistance = Math.abs(estimate - up);
	const upperLeftDistance = Math.abs(estimate - upperLeft);
	if (leftDistance <= upDistance && leftDistance <= upperLeftDistance) return left;
	if (upDistance <= upperLeftDistance) return up;
	return upperLeft;
}
