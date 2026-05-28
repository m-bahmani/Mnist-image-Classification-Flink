import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.flink.streaming.api.functions.source.SourceFunction;

public class MNISTJpgSource implements SourceFunction<byte[]> {

    private static final long serialVersionUID = 1L;
    private final String mnistJpgPath;
    private volatile boolean isRunning = true;

    public MNISTJpgSource(String mnistJpgPath) {
        this.mnistJpgPath = mnistJpgPath;
    }
    //sending 1 image at a time
    // @Override
    // public void run(SourceContext<byte[]> ctx) throws Exception {
    //     Path directory = Paths.get(mnistJpgPath);

    //     try {
    //         Files.walk(directory)
    //                 .filter(Files::isRegularFile)
    //                 .filter(file -> file.toString().endsWith(".png"))
    //                 .forEach(file -> {
    //                     if (!isRunning) {
    //                         return;
    //                     }
    //                     try {
    //                         byte[] imageBytes = Files.readAllBytes(file);
    //                         ctx.collect(imageBytes);
    //                         Thread.sleep(1000);
    //                     } catch (IOException | InterruptedException e) {
    //                         e.printStackTrace();
    //                     }
    //                 });
    //     } catch (IOException e) {
    //         e.printStackTrace();
    //     }
    // }
    //sending 6 images as a merged image without Id + Index
    // @Override
    // public void run(SourceContext<byte[]> ctx) throws Exception {
    //     Path directory = Paths.get(mnistJpgPath);
    //     try {
    //         List<byte[]> imageList = new ArrayList<>();
    //         Files.walk(directory)
    //             .filter(Files::isRegularFile)
    //             .filter(file -> file.toString().endsWith(".png"))
    //             .forEach(file -> {
    //                 if (!isRunning) {
    //                     return;
    //                 }
    //                 try {
    //                     byte[] imageBytes = Files.readAllBytes(file);
    //                      byte[] delimiter = new byte[] {(byte) 0x00, (byte) 0x00, (byte) 0x00, (byte) 0xff, 
    //         (byte) 0x00, (byte) 0x00, (byte) 0x00, (byte) 0xff}; // this delimiter is highly unlikely to appear [0,0,0,-1,0,0,0,-1]
    //                     imageList.add(imageBytes);
    //                     imageList.add(delimiter);
    //                     if (imageList.size() >= 6) {
    //                         // Merge the 6 images into one and collect
    //                         byte[] mergedImage = mergeImages(imageList);
    //                         //System.out.println(Arrays.toString(mergedImage)); // Print as a readable string
    //                         ctx.collect(mergedImage);
    //                         Thread.sleep(1000);
    //                         // Clear the list for the next set of images
    //                         imageList.clear();
    //                     }
    //                 } catch (IOException | InterruptedException e) {
    //                     e.printStackTrace();
    //                 }
    //             });
    //         // If there are remaining images in the list, merge and collect them
    //         if (!imageList.isEmpty()) {
    //             byte[] mergedImage = mergeImages(imageList);
    //             ctx.collect(mergedImage);
    //             Thread.sleep(1000);
    //         }
    //     } catch (IOException e) {
    //         e.printStackTrace();
    //     }
    // }
    //sending 6 images as a merged image with Id and index in merged image without limitation of 100 tuples
//  @Override
//     public void run(SourceContext<byte[]> ctx) throws Exception {
//         Path directory = Paths.get(mnistJpgPath);
//         try {
//             List<byte[]> imageList = new ArrayList<>();
//             AtomicInteger uniqueIdentifier = new AtomicInteger(1); // Initialize the unique identifier
//             Files.walk(directory)
//                 .filter(Files::isRegularFile)
//                 .filter(file -> file.toString().endsWith(".png"))
//                 .forEach(file -> {
//                     if (!isRunning) {
//                         return;
//                     }
//                     try {
//                         byte[] imageBytes = Files.readAllBytes(file);
//                          byte[] delimiter = new byte[] {(byte) 0x00, (byte) 0x00, (byte) 0x00, (byte) 0xff, 
//             (byte) 0x00, (byte) 0x00, (byte) 0x00, (byte) 0xff}; // this delimiter is highly unlikely to appear [0,0,0,-1,0,0,0,-1]
//                          // Determine the index based on the position in the list
//                         int index = imageList.size() / 3 + 1;
//                         byte[] idPlusInedx = new byte[] {(byte) uniqueIdentifier.get() , (byte) index};
//                         imageList.add(idPlusInedx);                        
//                         imageList.add(imageBytes);
//                         imageList.add(delimiter);
//                         if (imageList.size() >= 18) {
//                             // Merge the 6 images into one and collect
//                             byte[] mergedImage = mergeImages(imageList);
//                             System.out.println(Arrays.toString(mergedImage)); // Print as a readable string
//                             ctx.collect(mergedImage);
//                             Thread.sleep(1000);
//                             // Clear the list for the next set of images
//                             imageList.clear();
//                             // Increment the unique identifier for the next set of images
//                             uniqueIdentifier.incrementAndGet();
//                         }
//                     } catch (IOException | InterruptedException e) {
//                         e.printStackTrace();
//                     }
//                 });
//             // If there are remaining images in the list, merge and collect them
//             if (!imageList.isEmpty()) {
//                 byte[] mergedImage = mergeImages(imageList);
//                 ctx.collect(mergedImage);
//                 Thread.sleep(1000);
//             }
//         } catch (IOException e) {
//             e.printStackTrace();
//         }
//     }
    //sending 6 images as a merged image with Id and index in merged image with the limitation of 100 tuples
    @Override
    public void run(SourceContext<byte[]> ctx) throws Exception {
        
        Path directory = Paths.get(mnistJpgPath);

        try {
            List<byte[]> imageList = new ArrayList<>();
            AtomicInteger uniqueIdentifier = new AtomicInteger(1); // Initialize the unique identifier
            AtomicInteger tupleCounter = new AtomicInteger(0); // Initialize the tuple counter
            final long[] timestamp = {Instant.now().toEpochMilli()}; // Initialize the timestamp once for 6 images
            //the start time
            final long[] tupleStartTime = {0}; // Use a mutable array to hold the start time

            Files.walk(directory)
                    .filter(Files::isRegularFile)
                    .filter(file -> file.toString().endsWith(".png"))
                    .forEach(file -> {
                        if (!isRunning || tupleCounter.get() >= 100) {
                            isRunning = false;
                            return;
                        }
                        try {
                              // If this is the first image in the batch, record the start time
                if (imageList.isEmpty()) {
                    tupleStartTime[0] = System.nanoTime(); // Record when the tuple starts processing
                }
                            byte[] imageBytes = Files.readAllBytes(file);
                            byte[] delimiter = new byte[]{(byte) 0x00, (byte) 0x00, (byte) 0x00, (byte) 0xff,
                                (byte) 0x00, (byte) 0x00, (byte) 0x00, (byte) 0xff}; // this delimiter is highly unlikely to appear [0,0,0,-1,0,0,0,-1]
                            byte[] idPlusIndexPlusTimestamp = new byte[10];
                            // Determine the index based on the position in the list
                            int index = imageList.size() / 3 + 1;
                            // Add unique identifier
                            idPlusIndexPlusTimestamp[0] = (byte) uniqueIdentifier.get();
                            // Add index
                            idPlusIndexPlusTimestamp[1] = (byte) index;
                            // Add timestamp (long, 8 bytes)
                            byte[] timestampBytes = ByteBuffer.allocate(8).putLong(timestamp[0]).array();
                            System.arraycopy(timestampBytes, 0, idPlusIndexPlusTimestamp, 2, 8);

                            imageList.add(idPlusIndexPlusTimestamp);
                            imageList.add(imageBytes);
                            imageList.add((delimiter));

                            if (imageList.size() >= 18) {
                                System.out.println("first Current Time: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
                                // Merge the 6 images into one and collect
                                byte[] mergedImage = mergeImages(imageList);
                                System.out.println(Arrays.toString(mergedImage)); // Print as a readable string
                                ctx.collect(mergedImage);
                                tupleCounter.incrementAndGet(); // Increment the tuple counter

                                // Record end time and calculate execution time
                                long tupleEndTime = System.nanoTime();
                                long tupleExecutionTime = (tupleEndTime - tupleStartTime[0]) / 1_000_000; // Convert to milliseconds
           
                                // Print the result
                                System.out.println("Execution Time: " + tupleExecutionTime + " ms");

                                // Clear the list for the next set of images
                                imageList.clear();
                                // Increment the unique identifier for the next set of images
                                uniqueIdentifier.incrementAndGet();
                                // Reset the timestamp for the next batch
                                timestamp[0] = Instant.now().toEpochMilli();
                                // Add delay to control the data rate
                                Thread.sleep(1000);  // 1 second delay (1 tuple every 1 seconds which is the best datarate)
                            }
                        } catch (IOException | InterruptedException e) {
                            e.printStackTrace();
                        }
                    });

            // If there are remaining images in the list, merge and collect them
            if (!imageList.isEmpty() && isRunning && tupleCounter.get() < 100) {
                 long start = System.nanoTime(); // Start time for the remaining tuple

                byte[] mergedImage = mergeImages(imageList);
                ctx.collect(mergedImage);
                tupleCounter.incrementAndGet(); // Increment the tuple counter

                // Record the end time
                long end = System.nanoTime();
                // Calculate the execution time in milliseconds
                long executionTime = (end - start) / 1_000_000;        
                // Print the result
                System.out.println("Execution Time: " + executionTime + " ms");
                
            } 
        } catch (IOException e) {
            e.printStackTrace();
        } finally {
            isRunning = false; // Ensure the source stops running after processing
        }
    }

    // Merge multiple images into one
    private byte[] mergeImages(List<byte[]> imageList) {
        // For concatenating the images horizontally
        ByteArrayOutputStream mergedStream = new ByteArrayOutputStream();
        for (byte[] imageBytes : imageList) {
            try {
                mergedStream.write(imageBytes);
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
        return mergedStream.toByteArray();
    }

    @Override
    public void cancel() {
        isRunning = false;
    }
}
