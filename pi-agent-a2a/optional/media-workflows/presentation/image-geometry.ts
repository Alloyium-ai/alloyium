import { open, readFile } from "node:fs/promises";
import type { PlannedRect } from "./layout-engine.ts";

export interface RasterDimensions {
	width: number;
	height: number;
}

export interface ImagePlacement {
	box: PlannedRect;
	contentRect: PlannedRect;
	mode: "contain" | "cover";
	pixelDensityX: number;
	pixelDensityY: number;
	distortion: number;
}

export async function readRasterDimensions(filePath: string): Promise<RasterDimensions> {
	const handle = await open(filePath, "r");
	try {
		const header = Buffer.alloc(32);
		const { bytesRead } = await handle.read(header, 0, header.length, 0);
		if (bytesRead >= 24 && header.subarray(0, 8).equals(Buffer.from("89504e470d0a1a0a", "hex"))) {
			return { width: header.readUInt32BE(16), height: header.readUInt32BE(20) };
		}
	} finally {
		await handle.close();
	}
	const bytes = await readFile(filePath);
	const source = bytes.subarray(0, Math.min(bytes.length, 4096)).toString("utf8");
	if (/^\s*(?:<\?xml[^>]*>\s*)?<svg\b/i.test(source)) {
		const width = numericSvgDimension(/\bwidth=["']([\d.]+)(?:px)?["']/i.exec(source)?.[1]);
		const height = numericSvgDimension(/\bheight=["']([\d.]+)(?:px)?["']/i.exec(source)?.[1]);
		if (width && height) return { width, height };
		const viewBox = /\bviewBox=["'][\d.-]+[\s,]+[\d.-]+[\s,]+([\d.]+)[\s,]+([\d.]+)["']/i.exec(source);
		if (viewBox) return { width: Number(viewBox[1]), height: Number(viewBox[2]) };
	}
	if (bytes.length >= 10 && bytes[0] === 0xff && bytes[1] === 0xd8) {
		let offset = 2;
		while (offset + 9 < bytes.length) {
			if (bytes[offset] !== 0xff) { offset += 1; continue; }
			const marker = bytes[offset + 1]!;
			if (marker === 0xd8 || marker === 0xd9) { offset += 2; continue; }
			const length = bytes.readUInt16BE(offset + 2);
			if (length < 2 || offset + length + 2 > bytes.length) break;
			if ([0xc0, 0xc1, 0xc2, 0xc3, 0xc5, 0xc6, 0xc7, 0xc9, 0xca, 0xcb, 0xcd, 0xce, 0xcf].includes(marker)) {
				return { height: bytes.readUInt16BE(offset + 5), width: bytes.readUInt16BE(offset + 7) };
			}
			offset += length + 2;
		}
	}
	throw new Error(`Unsupported or invalid raster image: ${filePath}`);
}

function numericSvgDimension(value: string | undefined): number | undefined {
	if (!value) return undefined;
	const parsed = Number(value);
	return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined;
}

export function imagePlacement(dimensions: RasterDimensions, box: PlannedRect, mode: "contain" | "cover" = "contain"): ImagePlacement {
	if (dimensions.width <= 0 || dimensions.height <= 0 || box.w <= 0 || box.h <= 0) throw new Error("Image and placement dimensions must be positive");
	const sourceRatio = dimensions.width / dimensions.height;
	const boxRatio = box.w / box.h;
	let contentWidth: number;
	let contentHeight: number;
	if ((mode === "contain" && sourceRatio >= boxRatio) || (mode === "cover" && sourceRatio < boxRatio)) {
		contentWidth = box.w;
		contentHeight = box.w / sourceRatio;
	} else {
		contentHeight = box.h;
		contentWidth = box.h * sourceRatio;
	}
	const contentRect = {
		x: box.x + (box.w - contentWidth) / 2,
		y: box.y + (box.h - contentHeight) / 2,
		w: contentWidth,
		h: contentHeight,
	};
	const renderedRatio = contentRect.w / contentRect.h;
	return {
		box,
		contentRect,
		mode,
		pixelDensityX: dimensions.width / contentRect.w,
		pixelDensityY: dimensions.height / contentRect.h,
		distortion: Math.abs(renderedRatio / sourceRatio - 1),
	};
}
