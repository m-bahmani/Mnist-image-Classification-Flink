//import org.apache.commons.math3.fitting.leastsquares.LeastSquaresProblem.Evaluation;
import org.apache.flink.api.common.eventtime.AscendingTimestampsWatermarks;
import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.TimestampAssignerSupplier;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.function.BiConsumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.imageio.ImageIO;
import javax.media.jai.JAI;
import javax.media.jai.KernelJAI;
import javax.media.jai.PlanarImage;
import javax.media.jai.RenderedImageAdapter;
import javax.media.jai.iterator.RandomIter;
import javax.media.jai.iterator.RandomIterFactory;
import javax.media.jai.operator.ConvolveDescriptor;
import javax.media.jai.operator.MedianFilterDescriptor;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.source.SourceFunction;


import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.java.tuple.Tuple17;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import java.awt.image.BufferedImage;
import java.io.File;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.io.ByteArrayOutputStream;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.datavec.image.loader.NativeImageLoader;
import org.deeplearning4j.eval.Evaluation;
import org.deeplearning4j.nn.multilayer.MultiLayerNetwork;
import org.deeplearning4j.util.ModelSerializer;
import org.nd4j.linalg.api.ndarray.INDArray;
import org.nd4j.linalg.dataset.api.preprocessor.ImagePreProcessingScaler;

public class NineOperatorJob {


    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.disableOperatorChaining(); // so each operator is a separate task
        env.setParallelism(1);
        String mnistJpgPath = "/home/ar81180/flink-1.19.2/mnist_png/testing";
        DataStream<byte[]> imageStream = env.addSource(new MNISTJpgSource(mnistJpgPath)) 
        .slotSharingGroup("source-node").setParallelism(1);
       

        DataStream<byte[]> splittedStream = imageStream.flatMap(new RichFlatMapFunction<byte[], byte[]>() {
            private byte[] delimiter = new byte[]{(byte) 0x00, (byte) 0x00, (byte) 0x00, (byte) 0xff,
                (byte) 0x00, (byte) 0x00, (byte) 0x00, (byte) 0xff};

            @Override
            public void flatMap(byte[] value, Collector<byte[]> out) throws Exception {
                 // Record the start time
                                long startTime = System.nanoTime();

                                // Split the received byte array using the delimiter
                                List<byte[]> splitImages = SplitImagesFunction(value, delimiter);
                                // Emit each split image as a separate byte array
                                for (byte[] splitImage : splitImages) {
                                    //System.out.println(Arrays.toString(splitImage)); // Print as a readable string
                                    out.collect(splitImage);

                                }
                                // Record the end time
                                long endTime = System.nanoTime();
                                // Calculate the execution time in milliseconds
                                long executionTime = (endTime - startTime) / 1_000_000;        
                                // Print the result
                                System.out.println("Execution Time: " + executionTime + " ms");

                            }

                            private List<byte[]> SplitImagesFunction(byte[] value, byte[] delimiter2) {

                                List<byte[]> splitData = new ArrayList<>();
                                int offset = 0;
                                int length = value.length;

                                while (offset < length) {
                                    int delimiterIndex = findDelimiterIndex(value, offset, length, delimiter2);

                                    if (delimiterIndex != -1) {
                                        byte[] split = new byte[delimiterIndex - offset];
                                        System.arraycopy(value, offset, split, 0, delimiterIndex - offset);
                                        splitData.add(split);
                                        offset = delimiterIndex + delimiter2.length;
                                    } else {
                                        // No more delimiter found, collect the remaining data
                                        byte[] split = new byte[length - offset];
                                        System.arraycopy(value, offset, split, 0, length - offset);
                                        splitData.add(split);
                                        break;
                                    }
                                }

                                return splitData;
                            }

                            private int findDelimiterIndex(byte[] value, int offset, int length, byte[] delimiter2) {
                                for (int i = offset; i <= length - delimiter2.length; i++) {
                                    boolean found = true;
                                    for (int j = 0; j < delimiter2.length; j++) {
                                        if (value[i + j] != delimiter2[j]) {
                                            found = false;
                                            break;
                                        }
                                    }
                                    if (found) {
                                        return i;
                                    }
                                }
                                return -1; // Delimiter not found in the specified range
                            }
        })
        .slotSharingGroup("split-node").setParallelism(1);

               
        DataStream<byte[]> enhancedMedianStream = splittedStream.map(new MapFunction<byte[], byte[]>() {
                            @Override
                            public byte[] map(byte[] imageData) throws Exception {
                                return enhanceMedianImage(imageData);
                            }

                            private byte[] enhanceMedianImage(byte[] imageData) throws IOException {
                                // Record the start time
                                long startTime3 = System.nanoTime();

                                if (imageData.length < 10) {
                                    // The input byte array should be at least 10 bytes long to extract identifier and index and timestamp.
                                    // Handle this case appropriately.
                                    return imageData; // or throw an exception
                                }

                                // Extract the uniqueIdentifier and index and timestamp from the byte array
                                byte uniqueIdentifier = imageData[0];
                                byte index = imageData[1];
                                byte[] timestamp = new byte[]{imageData[2], imageData[3], imageData[4], imageData[5], imageData[6], imageData[7], imageData[8], imageData[9]};

                                // Extract the image bytes (skip the identifier and index and timestamp)
                                int imageBytesLength = imageData.length - 10;
                                byte[] imageBytes = new byte[imageBytesLength];
                                System.arraycopy(imageData, 10, imageBytes, 0, imageBytesLength);
                                // Convert byte array to BufferedImage
                                ByteArrayInputStream inputStream = new ByteArrayInputStream(imageBytes);
                                BufferedImage image = ImageIO.read(inputStream);

                                // Apply median filtering (to reduce salt and pepper niose)
                                PlanarImage enhancedImage = MedianFilterDescriptor.create(new RenderedImageAdapter(image), MedianFilterDescriptor.MEDIAN_MASK_SQUARE, 3, null);

                                // Convert enhanced image to byte array
                                ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
                                ImageIO.write(enhancedImage.getAsBufferedImage(), "png", outputStream);

                                // Get the filtered image bytes
                                byte[] filteredImageBytes = outputStream.toByteArray();

                                // Create a new byte array to include identifier, index, timestamp, and filtered image bytes
                                int resultLength = 10 + filteredImageBytes.length;
                                byte[] resultBytes = new byte[resultLength];

                                // Place the identifier and index and timestamp at the beginning of the result byte array
                                resultBytes[0] = uniqueIdentifier;
                                resultBytes[1] = index;
                                resultBytes[2] = timestamp[0];
                                resultBytes[3] = timestamp[1];
                                resultBytes[4] = timestamp[2];
                                resultBytes[5] = timestamp[3];
                                resultBytes[6] = timestamp[4];
                                resultBytes[7] = timestamp[5];
                                resultBytes[8] = timestamp[6];
                                resultBytes[9] = timestamp[7];

                                // Copy the filtered image bytes after the identifier and index and timestamp
                                System.arraycopy(filteredImageBytes, 0, resultBytes, 10, filteredImageBytes.length);

                                // Record the end time
                                long endTime3 = System.nanoTime();
                                // Calculate the execution time in milliseconds
                                long executionTime3 = (endTime3 - startTime3) / 1_000_000;        
                                // Print the result
                                System.out.println("Execution Time: " + executionTime3 + " ms");

                                // Return the result byte array
                                return resultBytes;
                            }
                        })
                        .slotSharingGroup("Median-node").setParallelism(1);

        DataStream<byte[]> enhancedMeanStream = enhancedMedianStream.map(new MapFunction<byte[], byte[]>() {
                            @Override
                            public byte[] map(byte[] imageData) throws Exception {
                                return enhanceMeanImage(imageData);
                            }

                            private byte[] enhanceMeanImage(byte[] imageData) throws IOException {

                                // Record the start time
                                long startTime4 = System.nanoTime();

                                if (imageData.length < 10) {
                                    // The input byte array should be at least 10 bytes long to extract identifier and index and timestamp.
                                    // Handle this case appropriately.
                                    return imageData; // or throw an exception
                                }

                                // Extract the uniqueIdentifier and index and timestamp from the byte array
                                byte uniqueIdentifier = imageData[0];
                                byte index = imageData[1];
                                byte[] timestamp = new byte[]{imageData[2], imageData[3], imageData[4], imageData[5], imageData[6], imageData[7], imageData[8], imageData[9]};

                                // Extract the image bytes (skip the identifier and index and timestamp)
                                int imageBytesLength = imageData.length - 10;
                                byte[] imageBytes = new byte[imageBytesLength];
                                System.arraycopy(imageData, 10, imageBytes, 0, imageBytesLength);
                                // Convert byte array to BufferedImage
                                ByteArrayInputStream inputStream = new ByteArrayInputStream(imageBytes);
                                BufferedImage image = ImageIO.read(inputStream);

                                // Apply mean filtering
                                PlanarImage enhancedImage = JAI.create("mean", new RenderedImageAdapter(image));

                                // Convert enhanced image to byte array
                                ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
                                ImageIO.write(enhancedImage.getAsBufferedImage(), "png", outputStream);

                                // Get the filtered image bytes
                                byte[] filteredImageBytes = outputStream.toByteArray();

                                // Create a new byte array to include identifier, index, timestamp, and filtered image bytes
                                int resultLength = 10 + filteredImageBytes.length;
                                byte[] resultBytes = new byte[resultLength];

                                // Place the identifier and index and timestamp at the beginning of the result byte array
                                resultBytes[0] = uniqueIdentifier;
                                resultBytes[1] = index;
                                resultBytes[2] = timestamp[0];
                                resultBytes[3] = timestamp[1];
                                resultBytes[4] = timestamp[2];
                                resultBytes[5] = timestamp[3];
                                resultBytes[6] = timestamp[4];
                                resultBytes[7] = timestamp[5];
                                resultBytes[8] = timestamp[6];
                                resultBytes[9] = timestamp[7];

                                // Copy the filtered image bytes after the identifier and index and timestamp
                                System.arraycopy(filteredImageBytes, 0, resultBytes, 10, filteredImageBytes.length);

                                 // Record the end time
                                long endTime4 = System.nanoTime();
                                // Calculate the execution time in milliseconds
                                long executionTime4 = (endTime4 - startTime4) / 1_000_000;        
                                // Print the result
                                System.out.println("Execution Time: " + executionTime4 + " ms");

                                // Return the result byte array
                                return resultBytes;
                            }
            })
            .slotSharingGroup("Mean-node").setParallelism(1);

        DataStream<byte[]> enhancedUnsharpStream = enhancedMeanStream.map(new MapFunction<byte[], byte[]>() {
                            @Override
                            public byte[] map(byte[] imageData) throws Exception {
                                return enhanceUnsharpImage(imageData);
                            }

                            private byte[] enhanceUnsharpImage(byte[] imageData) throws IOException {

                                // Record the start time
                                long startTime5 = System.nanoTime();

                                if (imageData.length < 10) {
                                    // The input byte array should be at least 10 bytes long to extract identifier and index and timestamp.
                                    // Handle this case appropriately.
                                    return imageData; // or throw an exception
                                }

                                // Extract the uniqueIdentifier and index and timestamp from the byte array
                                byte uniqueIdentifier = imageData[0];
                                byte index = imageData[1];
                                byte[] timestamp = new byte[]{imageData[2], imageData[3], imageData[4], imageData[5], imageData[6], imageData[7], imageData[8], imageData[9]};

                                // Extract the image bytes (skip the identifier and index and timestamp)
                                int imageBytesLength = imageData.length - 10;
                                byte[] imageBytes = new byte[imageBytesLength];
                                System.arraycopy(imageData, 10, imageBytes, 0, imageBytesLength);
                                // Convert byte array to BufferedImage
                                ByteArrayInputStream inputStream = new ByteArrayInputStream(imageBytes);
                                BufferedImage image = ImageIO.read(inputStream);

                                // Convert image to PlanarImage
                                PlanarImage planarImage = PlanarImage.wrapRenderedImage(image);

                                // Apply Unsharp Masking
                                PlanarImage enhancedImage = applyUnsharpMasking(planarImage);

                                // Convert enhanced image to byte array
                                ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
                                ImageIO.write(enhancedImage.getAsBufferedImage(), "png", outputStream);

                                // Get the filtered image bytes
                                byte[] filteredImageBytes = outputStream.toByteArray();

                                // Create a new byte array to include identifier, index, timestamp, and filtered image bytes
                                int resultLength = 10 + filteredImageBytes.length;
                                byte[] resultBytes = new byte[resultLength];

                                // Place the identifier and index and timestamp at the beginning of the result byte array
                                resultBytes[0] = uniqueIdentifier;
                                resultBytes[1] = index;
                                resultBytes[2] = timestamp[0];
                                resultBytes[3] = timestamp[1];
                                resultBytes[4] = timestamp[2];
                                resultBytes[5] = timestamp[3];
                                resultBytes[6] = timestamp[4];
                                resultBytes[7] = timestamp[5];
                                resultBytes[8] = timestamp[6];
                                resultBytes[9] = timestamp[7];

                                // Copy the filtered image bytes after the identifier and index and timestamp
                                System.arraycopy(filteredImageBytes, 0, resultBytes, 10, filteredImageBytes.length);

                                // Record the end time
                                long endTime5 = System.nanoTime();
                                // Calculate the execution time in milliseconds
                                long executionTime5 = (endTime5 - startTime5) / 1_000_000;        
                                // Print the result
                                System.out.println("Execution Time: " + executionTime5 + " ms");

                                // Return the result byte array
                                return resultBytes;
                            }

                            private PlanarImage applyUnsharpMasking(PlanarImage image) {
                                // Create a kernel for Unsharp Masking
                                float[] kernelData = {
                                    -1, -1, -1,
                                    -1, 9, -1,
                                    -1, -1, -1
                                };

                                KernelJAI kernel = new KernelJAI(3, 3, kernelData);

                                // Apply Convolve operation
                                PlanarImage sharpenedImage = ConvolveDescriptor.create(image, kernel, null);

                                return sharpenedImage;
                            }
            })
            .slotSharingGroup("Unsharp-node").setParallelism(1);

        DataStream<byte[]> enhancedContrastStream = enhancedUnsharpStream.map(new MapFunction<byte[], byte[]>() {
                            @Override
                            public byte[] map(byte[] imageData) throws Exception {
                                return enhanceContrastImage(imageData);
                            }

                            private byte[] enhanceContrastImage(byte[] imageData) throws IOException {

                                // Record the start time
                                long startTime7 = System.nanoTime();

                                if (imageData.length < 10) {
                                    // The input byte array should be at least 10 bytes long to extract identifier and index and timestamp.
                                    // Handle this case appropriately.
                                    return imageData; // or throw an exception
                                }

                                // Extract the uniqueIdentifier and index and timestamp from the byte array
                                byte uniqueIdentifier = imageData[0];
                                byte index = imageData[1];
                                byte[] timestamp = new byte[]{imageData[2], imageData[3], imageData[4], imageData[5], imageData[6], imageData[7], imageData[8], imageData[9]};

                                // Extract the image bytes (skip the identifier and index and timestamp)
                                int imageBytesLength = imageData.length - 10;
                                byte[] imageBytes = new byte[imageBytesLength];
                                System.arraycopy(imageData, 10, imageBytes, 0, imageBytesLength);
                                // Convert byte array to BufferedImage
                                ByteArrayInputStream inputStream = new ByteArrayInputStream(imageBytes);
                                BufferedImage image = ImageIO.read(inputStream);

                                // Convert image to PlanarImage
                                PlanarImage planarImage = PlanarImage.wrapRenderedImage(image);

                                // Perform contrast stretching
                                PlanarImage enhancedImage = stretchContrast(planarImage);

                                // Convert enhanced image to byte array
                                ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
                                ImageIO.write(enhancedImage.getAsBufferedImage(), "png", outputStream);

                                // Get the filtered image bytes
                                byte[] filteredImageBytes = outputStream.toByteArray();

                                // Create a new byte array to include identifier, index, timestamp, and filtered image bytes
                                int resultLength = 10 + filteredImageBytes.length;
                                byte[] resultBytes = new byte[resultLength];

                                // Place the identifier and index and timestamp at the beginning of the result byte array
                                resultBytes[0] = uniqueIdentifier;
                                resultBytes[1] = index;
                                resultBytes[2] = timestamp[0];
                                resultBytes[3] = timestamp[1];
                                resultBytes[4] = timestamp[2];
                                resultBytes[5] = timestamp[3];
                                resultBytes[6] = timestamp[4];
                                resultBytes[7] = timestamp[5];
                                resultBytes[8] = timestamp[6];
                                resultBytes[9] = timestamp[7];

                                // Copy the filtered image bytes after the identifier and index and timestamp
                                System.arraycopy(filteredImageBytes, 0, resultBytes, 10, filteredImageBytes.length);

                                 // Record the end time
                                long endTime7 = System.nanoTime();
                                // Calculate the execution time in milliseconds
                                long executionTime7 = (endTime7 - startTime7) / 1_000_000;        
                                // Print the result
                                System.out.println("Execution Time: " + executionTime7 + " ms");


                                // Return the result byte array
                                return resultBytes;
                            }

                            private PlanarImage stretchContrast(PlanarImage image) {
                                // Get minimum and maximum pixel values from the image
                                double[] extrema = getExtrema(image);
                                double minPixelValue = extrema[0];
                                double maxPixelValue = extrema[1];

                                // Normalize pixel values using contrast stretching
                                double scaleFactor = 255.0 / (maxPixelValue - minPixelValue);
                                double offset = -minPixelValue * scaleFactor;

                                // Create a RescaleDescriptor
                                double[] scaleFactors = {scaleFactor};
                                double[] offsets = {offset};
                                return JAI.create("rescale", image, scaleFactors, offsets);
                            }

                            private double[] getExtrema(PlanarImage image) {
                                int width = image.getWidth();
                                int height = image.getHeight();
                                int numBands = image.getNumBands();

                                double minValue = Double.MAX_VALUE;
                                double maxValue = Double.MIN_VALUE;

                                RandomIter iterator = RandomIterFactory.create(image, null);

                                for (int y = 0; y < height; y++) {
                                    for (int x = 0; x < width; x++) {
                                        for (int band = 0; band < numBands; band++) {
                                            double pixelValue = iterator.getSampleDouble(x, y, band);
                                            minValue = Math.min(minValue, pixelValue);
                                            maxValue = Math.max(maxValue, pixelValue);
                                        }
                                    }
                                }

                                return new double[]{minValue, maxValue};
                            }
            })
            .slotSharingGroup("Contrast-node").setParallelism(1);

        DataStream<byte[]> enhancedSobelStream = enhancedContrastStream.map(new MapFunction<byte[], byte[]>() {
                            @Override
                            public byte[] map(byte[] imageData) throws Exception {
                                return enhanceSobelImage(imageData);
                            }

                            private byte[] enhanceSobelImage(byte[] imageData) throws IOException {
                                // Record the start time
                                long startTime6 = System.nanoTime();
                                if (imageData.length < 10) {
                                    // The input byte array should be at least 10 bytes long to extract identifier and index and timestamp.
                                    // Handle this case appropriately.
                                    return imageData; // or throw an exception
                                }

                                // Extract the uniqueIdentifier and index and timestamp from the byte array
                                byte uniqueIdentifier = imageData[0];
                                byte index = imageData[1];
                                byte[] timestamp = new byte[]{imageData[2], imageData[3], imageData[4], imageData[5], imageData[6], imageData[7], imageData[8], imageData[9]};

                                // Extract the image bytes (skip the identifier and index and timestamp)
                                int imageBytesLength = imageData.length - 10;
                                byte[] imageBytes = new byte[imageBytesLength];
                                System.arraycopy(imageData, 10, imageBytes, 0, imageBytesLength);
                                // Convert byte array to BufferedImage
                                ByteArrayInputStream inputStream = new ByteArrayInputStream(imageBytes);
                                BufferedImage image = ImageIO.read(inputStream);

                                // Convert image to PlanarImage
                                PlanarImage planarImage = PlanarImage.wrapRenderedImage(image);

                                // Apply Sobel edge detection
                                PlanarImage enhancedImage = applySobelEdgeDetection(planarImage);

                                // Convert enhanced image to byte array
                                ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
                                ImageIO.write(enhancedImage.getAsBufferedImage(), "png", outputStream);

                                // Get the filtered image bytes
                                byte[] filteredImageBytes = outputStream.toByteArray();

                                // Create a new byte array to include identifier, index, timestamp, and filtered image bytes
                                int resultLength = 10 + filteredImageBytes.length;
                                byte[] resultBytes = new byte[resultLength];

                                // Place the identifier and index and timestamp at the beginning of the result byte array
                                resultBytes[0] = uniqueIdentifier;
                                resultBytes[1] = index;
                                resultBytes[2] = timestamp[0];
                                resultBytes[3] = timestamp[1];
                                resultBytes[4] = timestamp[2];
                                resultBytes[5] = timestamp[3];
                                resultBytes[6] = timestamp[4];
                                resultBytes[7] = timestamp[5];
                                resultBytes[8] = timestamp[6];
                                resultBytes[9] = timestamp[7];

                                // Copy the filtered image bytes after the identifier and index and timestamp
                                System.arraycopy(filteredImageBytes, 0, resultBytes, 10, filteredImageBytes.length);

                                // Record the end time
                                long endTime6 = System.nanoTime();
                                // Calculate the execution time in milliseconds
                                long executionTime6 = (endTime6 - startTime6) / 1_000_000;        
                                // Print the result
                                System.out.println("Execution Time: " + executionTime6 + " ms");

                                // Return the result byte array
                                return resultBytes;
                            }

                            private PlanarImage applySobelEdgeDetection(PlanarImage image) {
                                // Create a Sobel operator kernel for edge detection
                                float[] sobelData = {
                                    -1, 0, 1,
                                    -2, 0, 2,
                                    -1, 0, 1
                                };

                                KernelJAI sobelKernel = new KernelJAI(3, 3, sobelData);

                                // Apply Convolve operation
                                PlanarImage edgeDetectedImage = ConvolveDescriptor.create(image, sobelKernel, null);

                                return edgeDetectedImage;
                            }
            })
            .slotSharingGroup("Sobel-node").setParallelism(1);

        final int HEIGHT = 28;
        final int WIDTH = 28;
        final int N_OUTCOMES = 10;
        File modelFile = new File("trained_model.zip");
        MultiLayerNetwork model = ModelSerializer.restoreMultiLayerNetwork(modelFile);

        DataStream<String> processedStream = enhancedSobelStream.map(new MapFunction<byte[], String>() {
                            @Override
                            public String map(byte[] imageData) throws Exception {
                                // Record the start time
                                long startTime8 = System.nanoTime();

                                // Assuming that uniqueIdentifier is at the beginning and index follows
                                byte uniqueIdentifier = imageData[0];
                                byte index = imageData[1];
                                byte[] timestamp = new byte[]{imageData[2], imageData[3], imageData[4], imageData[5], imageData[6], imageData[7], imageData[8], imageData[9]};

                                // Skip the bytes for uniqueIdentifier and index and timestamp
                                byte[] imageBytes = Arrays.copyOfRange(imageData, 10, imageData.length);

                                NativeImageLoader nativeImageLoader = new NativeImageLoader(HEIGHT, WIDTH);
                                INDArray img = nativeImageLoader.asRowVector(new ByteArrayInputStream(imageBytes));
                                ImagePreProcessingScaler scaler = new ImagePreProcessingScaler(0, 1); // Normalize the pixel values from [0,255] to [0,1]
                                scaler.transform(img);

                                INDArray output = model.output(img, false);
                                int predictedClass = output.argMax(1).getInt(0);
                                double confidenceScore = output.getDouble(predictedClass);

                                Evaluation eval = new Evaluation(N_OUTCOMES);
                                eval.eval(predictedClass, predictedClass);

                                // Record the end time
                                long endTime8 = System.nanoTime();
                                // Calculate the execution time in milliseconds
                                long executionTime8 = (endTime8 - startTime8) / 1_000_000;        
                                // Print the result
                                System.out.println("Execution Time: " + executionTime8 + " ms");

                                // Return the result in the desired format
                                return "The confidence of image number " + (int) uniqueIdentifier + " with index " + (int) index + " produced at " + Arrays.toString(timestamp) + " is: " + confidenceScore + "\n" + eval.stats();
                            }
        })
        .slotSharingGroup("classifier-node-1").setParallelism(1);

         // Convert DataStream<String> to DataStream<byte[]>
        DataStream<byte[]> convertedStream = processedStream.map(new StringToByteArrayMapper())
        .slotSharingGroup("classifier-node-1").setParallelism(1);

        DataStream<Tuple5<Integer, Integer, Double, String, Integer>> parsedStream = convertedStream.map(new ParseInputMapFunction())
        .slotSharingGroup("average-node").setParallelism(1);

          // Key by image number and timestamp and calculate average confidence score
                        DataStream<Tuple4<Integer, String, List<Integer>, Double>> averageConfidenceStream = parsedStream
                                .keyBy(0)
                                .map(new CalculateAverageMapFunction())
                                .slotSharingGroup("average-node").setParallelism(1);
       
        averageConfidenceStream.map(new TimestampMapper()).writeAsText("average_confidence_9operator.txt", FileSystem.WriteMode.OVERWRITE).slotSharingGroup("print-node").setParallelism(1);


        env.execute("Nine Operator Flink Job");
    }

   // MapFunction to parse input and extract image number, index, confidence score, timestamp, and classified number
    public static class ParseInputMapFunction implements MapFunction<byte[], Tuple5<Integer, Integer, Double, String, Integer>> {

        @Override
        public Tuple5<Integer, Integer, Double, String, Integer> map(byte[] input) throws Exception {
            // Convert byte array to string
            String inputString = new String(input, StandardCharsets.UTF_8);

            // Define the regular expression patterns
            String regex = "The confidence of image number (\\d+) with index (\\d+) produced at \\[(.*?)\\] is: (\\d+\\.\\d+)";
            Pattern pattern = Pattern.compile(regex);
            Matcher matcher = pattern.matcher(inputString);

            String regex2 = "classified by model as (\\d+)";
            Pattern pattern2 = Pattern.compile(regex2);
            Matcher matcher2 = pattern2.matcher(inputString);

            // Check if the patterns are found
            if (matcher.find() && matcher2.find()) {
                // Extract values from the matched groups
                int uniqueIdentifier = Integer.parseInt(matcher.group(1));
                int index = Integer.parseInt(matcher.group(2));
                String timestamp = matcher.group(3); // Extract the timestamp as a string
                double confidenceScore = Double.parseDouble(matcher.group(4));
                int classifiedNumber = Integer.parseInt(matcher2.group(1));

                // Return the extracted values as a Tuple5
                return new Tuple5<>(uniqueIdentifier, index, confidenceScore, timestamp, classifiedNumber);
            } else {
                // Handle the case where the patterns are not found
                System.err.println("Pattern not found in input: " + inputString);
                return new Tuple5<>(-1, -1, 0.0, "N/A", -1); // Adjust the default values accordingly
            }
        }
    }

     public static class CalculateAverageMapFunction implements MapFunction<Tuple5<Integer, Integer, Double, String, Integer>, Tuple4<Integer, String, List<Integer>, Double>> {

        private final Map<String, Tuple2<Double, List<Integer>>> sumClassifiedMap = new HashMap<>();

        @Override
        public Tuple4<Integer, String, List<Integer>, Double> map(Tuple5<Integer, Integer, Double, String, Integer> input) throws Exception {
            // Record the start time
            long startTime9 = System.nanoTime();

            int uniqueIdentifier = input.f0;
            String timestamp = input.f3;
            double confidenceScore = input.f2;
            int classifiedNumber = input.f4;

            // Create a key using uniqueIdentifier and timestamp
            String key = uniqueIdentifier + "|" + timestamp;

            if (!sumClassifiedMap.containsKey(key)) {
                // First occurrence, initialize sum and list of classified numbers
                List<Integer> classifiedNumbers = new ArrayList<>();
                classifiedNumbers.add(classifiedNumber);
                sumClassifiedMap.put(key, new Tuple2<>(confidenceScore, classifiedNumbers));
            } else {
                // Update sum and add classifiedNumber to the list for existing key
                Tuple2<Double, List<Integer>> current = sumClassifiedMap.get(key);
                double newSum = current.f0 + confidenceScore;
                List<Integer> classifiedNumbers = current.f1;
                classifiedNumbers.add(classifiedNumber);
                sumClassifiedMap.put(key, new Tuple2<>(newSum, classifiedNumbers));
            }

            // Calculate average and emit result
            Tuple2<Double, List<Integer>> result = sumClassifiedMap.get(key);
            double average = result.f0 / result.f1.size();

             // Record the end time
             long endTime9 = System.nanoTime();
             // Calculate the execution time in milliseconds
             long executionTime9 = (endTime9 - startTime9) / 1_000_000;        
             // Print the result
             System.out.println("Execution Time: " + executionTime9 + " ms");
             
            return new Tuple4<>(uniqueIdentifier, timestamp, result.f1, average);
        }
    }

    public static class TimestampMapper implements MapFunction<Tuple4<Integer, String, List<Integer>, Double>, Tuple5<Integer, List<Integer>, Double, String, String>> {

    @Override
    public Tuple5<Integer, List<Integer>, Double, String, String> map(Tuple4<Integer, String, List<Integer>, Double> value) throws Exception {
        // Print the current timestamp for debug purposes
        String currentTimestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"));
        System.out.println("Current Timestamp: " + currentTimestamp);

        // Assuming value.f1 contains the byte array representation of the timestamp in string form
        String[] byteStrings = value.f1.split(",");
        byte[] timestampBytes = new byte[byteStrings.length];
        for (int i = 0; i < byteStrings.length; i++) {
            timestampBytes[i] = Byte.parseByte(byteStrings[i].trim());
        }

        // Convert byte array to long
        long timestampMillis = ByteBuffer.wrap(timestampBytes).getLong();

        // Convert long to LocalDateTime
        Instant timestampInstant = Instant.ofEpochMilli(timestampMillis);
        LocalDateTime dateTime = LocalDateTime.ofInstant(timestampInstant, ZoneId.systemDefault());
        String formattedTimestamp = dateTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"));

        // Print the formatted timestamp
        System.out.println("Formatted Timestamp: " + formattedTimestamp);

        // Return the original tuple unchanged
        return new Tuple5<>(value.f0, value.f2, value.f3, currentTimestamp, formattedTimestamp);
    }
    }
    
}
